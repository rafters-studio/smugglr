//! A program that keeps a file in step with a service smugglr does not know:
//! notes on a shelf in this program, reached through an adapter written here,
//! outside smugglr, with the functions `Place` asks for and no other.

use std::collections::BTreeMap;

use rstest::fixture;
use rstest_bdd::Slot;
use rstest_bdd_macros::{ScenarioState, given, then, when};
use smugglr::{Error as SyncError, Options, sync};
use smugglr_core::change::Change;
use smugglr_core::plan::SyncMode;
use smugglr_core::row_hash::row_hash;
use smugglr_place::{Error, Key, LocalFile, Place, Table};
use smugglr_sync::Engine;

use crate::setup::{NOTES, World, sql_on};
use crate::sync::quoted_notes;
use crate::week_of_selling::{moved, waits};

/// The service: each note's columns as SQLite's `quote()` text, by key. It
/// cannot run the engine's hash where the rows live, so its adapter does.
#[derive(Debug, Clone, Default)]
struct Shelf {
    notes: BTreeMap<Key, Vec<String>>,
    failing: bool,
}

fn hash(row: &[String]) -> [u8; 16] {
    row_hash(&row.iter().map(String::as_str).collect::<Vec<_>>())
}

const FAILS: &str = "the shelf fell off the wall";

impl Place for Shelf {
    fn address(&self) -> &'static str {
        "shelf://notes"
    }

    fn tables(&mut self) -> Result<Vec<Table>, Error> {
        Ok(vec![Table {
            name: "notes".to_owned(),
            columns: ["id", "body", "created_at"].map(str::to_owned).to_vec(),
            types: ["TEXT", "TEXT", "INTEGER"].map(str::to_owned).to_vec(),
            key: vec!["id".to_owned()],
            self_keyed: false,
        }])
    }

    fn hashes(&mut self, _: &Table) -> Result<Vec<(Key, [u8; 16])>, Error> {
        let hashed = |(key, row): (&Key, &Vec<String>)| (key.clone(), hash(row));
        Ok(self.notes.iter().map(hashed).collect())
    }

    fn rows(&mut self, _: &Table, keys: &[Key]) -> Result<Vec<Vec<String>>, Error> {
        Ok(keys
            .iter()
            .filter_map(|key| self.notes.get(key).cloned())
            .collect())
    }

    fn write(&mut self, _: &Table, changes: &[Change]) -> Result<Vec<Key>, Error> {
        if self.failing {
            return Err(Error::Adapter(FAILS.to_owned()));
        }
        let mut written = Vec::new();
        for change in changes {
            // Only where the note is still what the change was made from.
            if self.notes.get(&change.key).map(|row| hash(row)) != change.from {
                continue;
            }
            if change.to.is_some() {
                self.notes.insert(change.key.clone(), change.values.clone());
            } else {
                self.notes.remove(&change.key);
            }
            written.push(change.key.clone());
        }
        Ok(written)
    }
}

/// The service, both sides before the last sync, and what that answered.
#[derive(Debug, Default, ScenarioState)]
pub(crate) struct Adapted {
    shelf: Slot<Shelf>,
    before: Slot<[Vec<Vec<String>>; 2]>,
    /// The record as text, or the error's words.
    answer: Slot<Result<String, String>>,
}

#[fixture]
pub(crate) fn adapted() -> Adapted {
    Adapted::default()
}

fn quoted(id: &str, body: &str, at: u32) -> (Key, Vec<String>) {
    let id = format!("'{id}'");
    (
        vec![id.clone()],
        vec![id, format!("'{body}'"), at.to_string()],
    )
}

impl Adapted {
    /// The file's notes and the service's.
    fn each(&self, world: &World) -> Result<[Vec<Vec<String>>; 2], String> {
        let file = quoted_notes(&world.source.get().ok_or("no file")?)?;
        let service = self.shelf.get().ok_or("no service")?;
        Ok([file, service.notes.into_values().collect()])
    }

    fn sync(&self, world: &World, options: Options) -> Result<(), String> {
        self.before.set(self.each(world)?);
        let path = world.source.get().ok_or("no file")?;
        let mut file = LocalFile::open(&path).map_err(|err| err.to_string())?;
        let mut service = self.shelf.take().ok_or("no service")?;
        let options = Options {
            config_dir: Some(world.config()?),
            ..options
        };
        let answer = match sync(&mut file, &mut service, &options) {
            Ok(record) => Ok(record.to_string()),
            Err(SyncError::CutOff { cause, .. }) => Err(format!("cut off: {cause}")),
            Err(err) => Err(err.to_string()),
        };
        self.shelf.set(service);
        self.answer.set(answer);
        Ok(())
    }

    fn shelf(&self, change: impl FnOnce(&mut Shelf)) -> Result<(), String> {
        self.shelf
            .with_mut(change)
            .ok_or_else(|| "no service".to_owned())
    }

    /// The record is `want`, and both sides have the notes `ids`.
    fn both(&self, world: &World, want: &str, ids: &[&str]) -> Result<(), String> {
        let answer = self.answer.get().ok_or("nothing was synced")?;
        if answer.as_deref() != Ok(want) {
            return Err(format!("the program got {answer:#?}, not {want}"));
        }
        let [file, there] = self.each(world)?;
        let held: Vec<String> = file.iter().map(|row| row[0].replace('\'', "")).collect();
        if file == there && held == ids {
            Ok(())
        } else {
            Err(format!("the file has {file:?}, the service {there:?}"))
        }
    }

    fn unchanged(&self, world: &World, want: Result<String, String>) -> Result<(), String> {
        let (answer, each) = (self.answer.get(), self.each(world)?);
        if answer == Some(want) && self.before.get() == Some(each.clone()) {
            Ok(())
        } else {
            Err(format!(
                "the program got {answer:#?}, and the two have {each:?}"
            ))
        }
    }
}

fn on_the_file(world: &World, sql: &str) -> Result<(), String> {
    sql_on(&world.source.get().ok_or("no file")?, sql)
}

#[given(
    "a file of notes, and a service with another note, reached through an adapter with only the functions it must have"
)]
fn a_file_and_a_service(world: &World, adapted: &Adapted) -> Result<(), String> {
    let rows = "INSERT INTO notes VALUES ('n1', 'it''s first', 1), ('n2', NULL, 2)";
    world
        .source
        .set(world.place("field.db", &format!("{NOTES}; {rows}"))?);
    adapted.shelf.set(Shelf {
        notes: [quoted("n3", "third", 3)].into(),
        failing: false,
    });
    Ok(())
}

#[when("their program syncs the two")]
fn they_sync(world: &World, adapted: &Adapted) -> Result<(), String> {
    adapted.sync(world, Options::default())
}

#[then("both have all the notes, and the record weighs them")]
fn both_have_all(world: &World, adapted: &Adapted) -> Result<(), String> {
    let want = format!(
        "smugglr sync: done\n  first sync: a row on one side only is copied as new; deletes are not \
         seen\n  weight: 3 rows, 39 B in 1 table\n{}",
        moved("notes", [2, 1, 0, 0, 0, 0])
    );
    adapted.both(world, &want, &["n1", "n2", "n3"])
}

#[when("a note is edited and one deleted on the service, and one is added to the file")]
fn a_day(world: &World, adapted: &Adapted) -> Result<(), String> {
    on_the_file(world, "INSERT INTO notes VALUES ('n4', 'fourth', 4)")?;
    adapted.shelf(|shelf| {
        shelf.notes.extend([quoted("n1", "edited there", 5)]);
        shelf.notes.remove(&vec!["'n2'".to_owned()]);
    })
}

#[then("both have the same notes, and the record names the one deleted")]
fn it_names_the_deleted(world: &World, adapted: &Adapted) -> Result<(), String> {
    let moved = moved("notes", [1, 1, 0, 1, 0, 0]);
    let want = format!("smugglr sync: done\n{moved}    deleted in source: n2\n");
    adapted.both(world, &want, &["n1", "n3", "n4"])
}

#[when("both edit one note")]
fn both_edit(world: &World, adapted: &Adapted) -> Result<(), String> {
    on_the_file(world, "UPDATE notes SET body = 'mine' WHERE id = 'n3'")?;
    adapted.shelf(|shelf| shelf.notes.extend([quoted("n3", "theirs", 3)]))
}

#[then("the record stops on that note, and nothing has changed")]
fn it_stops(world: &World, adapted: &Adapted) -> Result<(), String> {
    let want = format!("smugglr sync: stopped\n{}", waits("notes", "n3"));
    adapted.unchanged(world, Ok(want))
}

#[when("their program syncs the two, and says the file's copy stays")]
fn the_file_stays(world: &World, adapted: &Adapted) -> Result<(), String> {
    let options = Options {
        sync_mode: SyncMode::Source,
        ..Options::default()
    };
    adapted.sync(world, options)
}

#[then("both have the same notes, and the record names the one replaced")]
fn it_names_the_replaced(world: &World, adapted: &Adapted) -> Result<(), String> {
    let moved = moved("notes", [1, 0, 0, 0, 1, 0]);
    let want = format!("smugglr sync: done\n{moved}    overwritten in target: n3\n");
    adapted.both(world, &want, &["n1", "n3", "n4"])
}

#[when("two notes are added to the file, and the service fails as it takes them")]
fn the_service_fails(world: &World, adapted: &Adapted) -> Result<(), String> {
    on_the_file(
        world,
        "INSERT INTO notes VALUES ('n5', 'fifth', 5), ('n6', 'sixth', 6)",
    )?;
    adapted.shelf(|shelf| shelf.failing = true)
}

#[then("the program gets the adapter's own words, and nothing has changed")]
fn its_own_words(world: &World, adapted: &Adapted) -> Result<(), String> {
    adapted.unchanged(world, Err(format!("cut off: {FAILS}")))
}

#[when("the service answers again")]
fn it_answers_again(adapted: &Adapted) -> Result<(), String> {
    adapted.shelf(|shelf| shelf.failing = false)
}

#[then("both have the same notes")]
fn both_have_the_same(world: &World, adapted: &Adapted) -> Result<(), String> {
    let want = format!("smugglr sync: done\n{}", moved("notes", [2, 0, 0, 0, 0, 0]));
    adapted.both(world, &want, &["n1", "n3", "n4", "n5", "n6"])
}

#[when("a note is added to the file, and their program picks the engine that asks statements")]
fn another_engine(world: &World, adapted: &Adapted) -> Result<(), String> {
    on_the_file(world, "INSERT INTO notes VALUES ('n7', 'seventh', 7)")?;
    let options = Options {
        engine: Engine::TwoJzGte,
        steering: smugglr_core::steering::Steering {
            all: Some("created_at".to_owned()),
            ..smugglr_core::steering::Steering::default()
        },
        ..Options::default()
    };
    adapted.sync(world, options)
}

#[then("the program is told the adapter cannot be asked one, and nothing has changed")]
fn it_cannot_be_asked(world: &World, adapted: &Adapted) -> Result<(), String> {
    let words = "shelf://notes cannot be asked a statement yet";
    adapted.unchanged(world, Err(words.to_owned()))
}
