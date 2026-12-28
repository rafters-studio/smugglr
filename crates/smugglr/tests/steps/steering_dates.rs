//! Steps for the dates in a steering column (FR-SMUGGLR-088): notes stamped
//! in one style or another, on either engine, and what the record and
//! `last_sync` say of them.

use rstest_bdd_macros::{given, then, when};

use crate::cli::config;
use crate::engine_2jz_gte::{differ, engine, last_sync, places, said, watch, watched_in};
use crate::setup::{World, rows_of, sql_on};

const NOTES: &str = "CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT, at TEXT)";

const STEERING: &str = "steering = \"at\"\n";

/// Two files each holding note `n1`, synced once on 2jz-gte with `settings`
/// so either engine finds what changes next, then `n1` edited in both and
/// stamped as `stamps` say, the source's first.
fn differing(
    world: &World,
    declared: &str,
    settings: &str,
    stamps: [&str; 2],
) -> Result<(), String> {
    let notes = NOTES.replace("at TEXT", &format!("at {declared}"));
    let rows = format!("{notes}; INSERT INTO notes VALUES ('n1', 'draft', NULL)");
    world.source.set(world.place("source.db", &rows)?);
    world.target.set(world.place("target.db", &rows)?);
    engine(world, settings)?;
    world.sync_ok()?;
    let [source, target] = stamps;
    differ(
        world,
        "notes",
        "n1",
        [
            &format!("body = 'source edit', at = '{source}'"),
            &format!("body = 'target edit', at = '{target}'"),
        ],
    )
}

#[given(
    "two places where a row was edited at 08:00 as JavaScript writes it and at 15:00 as SQLite writes it"
)]
fn edited_in_two_styles(world: &World) -> Result<(), String> {
    differing(
        world,
        "TEXT",
        STEERING,
        ["2026-12-26T08:00:00.000Z", "2026-12-26 15:00:00"],
    )
}

#[when("the agent runs smugglr sync on them with each engine and --sync-mode last")]
fn sync_on_each_engine(world: &World) -> Result<(), String> {
    let (source, target) = places(world)?;
    let edited = [&source, &target].map(|path| (path.clone(), std::fs::read(path)));
    let mut held = Vec::new();
    for name in ["2jz-gte", "b48"] {
        for (path, bytes) in &edited {
            let bytes = bytes.as_ref().map_err(|err| format!("{path}: {err}"))?;
            std::fs::write(path, bytes).map_err(|err| format!("{path}: {err}"))?;
        }
        config(world, &format!("engine = \"{name}\"\n{STEERING}"))?;
        world.sync(&["--sync-mode", "last"])?;
        for path in [&source, &target] {
            held.push(format!(
                "{name}: {:?}{}",
                watched_in(world, path)?,
                said(world)
            ));
        }
    }
    world
        .lines
        .set(held.into_iter().map(|line| (0.0, line)).collect());
    Ok(())
}

#[then("both places hold the 15:00 copy of that row each time")]
fn both_hold_the_later_each_time(world: &World) -> Result<(), String> {
    let copies = world.records.get().ok_or("no copy of the row was kept")?;
    let later = copies.get(1).ok_or("no copy stamped 15:00 was kept")?;
    let held = world.lines.get().ok_or("smugglr was not run")?;
    match held.iter().find(|(_, line)| !line.contains(later.as_str())) {
        None if held.len() == 4 => Ok(()),
        other => Err(format!("a place does not hold {later}: {other:?}")),
    }
}

#[given(
    "rows stamped later than last_sync are then added in the source, one in each style read with nothing set"
)]
fn added_in_each_style(world: &World) -> Result<(), String> {
    // Each past the cursor the sync before left, 3 seconds after 1970, and
    // before now.
    let styles = [
        "'1970-01-02 03:00:00'",
        "'1970-01-02 03:01'",
        "'1970-01-02 03:02:00.250'",
        "'1970-01-02'",
        "'1970-01-02T03:03:00'",
        "'1970-01-02T03:04:00.000Z'",
        "'1970-01-01T19:05:00-08:00'",
        "'1970-01-02 05:06:00 +02:00'",
        "97620",
        "1700000000.5",
        "1700000000000",
        "'018bcfe5-6800-7abc-9def-0123456789ab'",
        "'018bcfe568007abc9def0123456789ab'",
        "X'018BCFE568007ABC9DEF0123456789AB'",
    ];
    let rows: Vec<String> = styles
        .iter()
        .enumerate()
        .map(|(i, at)| format!("('s{i}', 'later', {at}, NULL)"))
        .collect();
    sql_on(
        &places(world)?.0,
        &format!("INSERT INTO notes VALUES {}", rows.join(", ")),
    )
}

#[given("a config whose format for a table's steering column is %d/%m/%Y")]
fn format_for_a_table(world: &World) -> Result<(), String> {
    config(
        world,
        "engine = \"2jz-gte\"\n[tables.notes]\nsteering = \"at\"\nformat = \"%d/%m/%Y\"\n",
    )
}

#[given(
    "two places where one row differs, stamped 03/04/2026 in the source and 20/03/2026 in the target"
)]
fn differ_day_first(world: &World) -> Result<(), String> {
    let written = std::fs::read_to_string(world.config()?.join("config.toml"))
        .map_err(|err| err.to_string())?;
    let settings = written.replace("engine = \"2jz-gte\"\n", "");
    differing(world, "TEXT", &settings, ["03/04/2026", "20/03/2026"])
}

#[given("two places where one row differs, stamped 03/04/2026 and 04/03/2026, with no format set")]
fn differ_with_no_format(world: &World) -> Result<(), String> {
    differing(world, "TEXT", STEERING, ["03/04/2026", "04/03/2026"])
}

#[then("the record names the column and the format line to add")]
fn names_the_column_and_the_line(world: &World) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    let printed = String::from_utf8_lossy(&output.stdout);
    if printed.contains("a value in at is not a date") && printed.contains("format = \"%d/%m/%Y\"")
    {
        Ok(())
    } else {
        Err(format!("the record names no column or line{}", said(world)))
    }
}

#[given("a config whose format for a steering column is not valid")]
fn format_not_valid(world: &World) -> Result<(), String> {
    config(world, &format!("{STEERING}format = \"%d/%Q\"\n"))
}

#[then("the error names the format")]
fn error_names_the_format(world: &World) -> Result<(), String> {
    let output = world.output.get().ok_or("smugglr was not run")?;
    if String::from_utf8_lossy(&output.stderr).contains("format is \"%d/%Q\"") {
        Ok(())
    } else {
        Err(format!("the error names no format{}", said(world)))
    }
}

#[given(
    "two places on the 2jz-gte engine whose newest row is stamped with a time zone other than UTC"
)]
fn newest_in_another_zone(world: &World) -> Result<(), String> {
    world.source.set(world.place(
        "source.db",
        &format!(
            "{NOTES}; INSERT INTO notes VALUES ('n1', 'one', '2026-12-26T14:00:00Z'), \
             ('n2', 'two', '2026-12-26T07:00:00-08:00')"
        ),
    )?);
    world.target.set(world.place("target.db", NOTES)?);
    engine(world, STEERING)
}

#[then("the config's last_sync for that table is that moment in UTC")]
fn last_sync_in_utc(world: &World) -> Result<(), String> {
    let held = last_sync(world)?;
    if held == ["notes = \"2026-12-26T15:00:00.000Z\""] {
        Ok(())
    } else {
        Err(format!("the config holds {held:?}{}", said(world)))
    }
}

/// A `UUIDv7` made at `millis`.
fn uuid(millis: u64) -> String {
    let time = format!("{millis:012x}");
    format!("{}-{}-7abc-9def-0123456789ab", &time[..8], &time[8..])
}

#[given("two places where one row differs, each copy with a UUIDv7 in its steering column")]
fn differ_by_uuid(world: &World) -> Result<(), String> {
    // The later in the source, and in capitals, which sort before the other's.
    let (later, earlier) = (uuid(0x019b_5d1c_2a41), uuid(0x019b_5d1c_2a40));
    differing(world, "TEXT", STEERING, [&later.to_uppercase(), &earlier])
}

#[then("both places hold the copy whose UUIDv7 is later")]
fn both_hold_the_later_uuid(world: &World) -> Result<(), String> {
    let (source, target) = places(world)?;
    let copies = world.records.get().ok_or("no copy of the row was kept")?;
    for path in [source, target] {
        let held = format!("{:?}", watched_in(world, &path)?);
        if held != copies[0] {
            return Err(format!("{path} holds {held}{}", said(world)));
        }
    }
    Ok(())
}

#[given(
    "two places synced on the 2jz-gte engine, with the UUIDv7 primary key named as the steering column"
)]
fn synced_by_the_key(world: &World) -> Result<(), String> {
    let id = uuid(0x019b_5d1c_2a40);
    world.source.set(world.place(
        "source.db",
        &format!("{NOTES}; INSERT INTO notes VALUES ('{id}', 'draft', NULL)"),
    )?);
    world.target.set(world.place("target.db", NOTES)?);
    engine(world, "steering = \"id\"\n")?;
    world.sync_ok()?;
    watch(world, "notes", &id);
    Ok(())
}

#[given("a row is then edited in the source")]
fn edited_in_the_source(world: &World) -> Result<(), String> {
    sql_on(&places(world)?.0, "UPDATE notes SET body = 'edited'")
}

#[given("two places where one row differs, with version 10 in the source and 9 in the target")]
fn differ_by_version(world: &World) -> Result<(), String> {
    differing(world, "INTEGER", STEERING, ["10", "9"])
}

#[given("two places synced on the 2jz-gte engine, with a format set for the steering column")]
fn synced_with_a_format(world: &World) -> Result<(), String> {
    world.source.set(world.place(
        "source.db",
        &format!("{NOTES}; INSERT INTO notes VALUES ('n1', 'one', '25/12/2026')"),
    )?);
    world.target.set(world.place("target.db", NOTES)?);
    engine(world, &format!("{STEERING}format = \"%d/%m/%Y\"\n"))?;
    world.sync_ok()
}

#[given("a row is then added in the source")]
fn added_in_the_source(world: &World) -> Result<(), String> {
    watch(world, "notes", "n2");
    sql_on(
        &places(world)?.0,
        "INSERT INTO notes VALUES ('n2', 'two', '26/12/2026')",
    )
}

#[then("the target's copy of that row has the same steering text")]
fn same_steering_text(world: &World) -> Result<(), String> {
    let held = rows_of(&places(world)?.1, "SELECT at FROM notes WHERE id = 'n2'")?;
    if held == [["Text(\"26/12/2026\")"]] {
        Ok(())
    } else {
        Err(format!("the target holds {held:?}{}", said(world)))
    }
}
