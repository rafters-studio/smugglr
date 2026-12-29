//! What a sync does when a service's table is read in pages and a row is
//! missed, does not fit, or changes meanwhile.

use std::cell::Cell;
use std::path::PathBuf;
use std::rc::Rc;

use rusqlite::{Connection, params_from_iter};
use serde_json::{Value as Json, json};
use smugglr_core::steering::Steering;
use smugglr_place::{HttpSql, LocalFile, Transport};

use super::{Engine, Options, sync};

type Tried = Result<(), Box<dyn std::error::Error>>;

/// The key of a row each page loses, and what the app runs after each page.
type Meanwhile = Rc<Cell<[&'static str; 2]>>;

/// An HTTP-SQL service over a `SQLite` database, its parameters text.
#[derive(Debug)]
struct Service(Connection, Meanwhile);

impl Service {
    fn run(&self, statement: &Json) -> rusqlite::Result<Json> {
        let sql = statement["sql"].as_str().unwrap_or("");
        let params = statement["params"].as_array().into_iter().flatten();
        let params = params_from_iter(params.map(Json::as_str));
        let mut prepared = self.0.prepare(sql)?;
        let width = prepared.column_count();
        if width == 0 {
            return Ok(json!({"rows": [], "rowsAffected": prepared.execute(params)?}));
        }
        let cell = |row: &rusqlite::Row, i| {
            Ok(match row.get(i)? {
                rusqlite::types::Value::Integer(n) => json!(n),
                rusqlite::types::Value::Text(text) => json!(text),
                _ => Json::Null,
            })
        };
        let rows = prepared
            .query_map(params, |row| (0..width).map(|i| cell(row, i)).collect())?
            .collect::<rusqlite::Result<Vec<Vec<Json>>>>()?;
        Ok(json!({ "rows": rows }))
    }
}

impl Transport for Service {
    fn send(&self, request: &Json) -> Result<(bool, Json), String> {
        let words = |err: rusqlite::Error| format!("{err}: {request}");
        if let Some(batch) = request["batch"].as_array() {
            let results: Result<Vec<Json>, _> = batch.iter().map(|one| self.run(one)).collect();
            return Ok((true, json!({"results": results.map_err(words)?})));
        }
        let mut answer = self.run(request).map_err(words)?;
        let page = request["sql"]
            .as_str()
            .is_some_and(|sql| sql.contains(" LIMIT "));
        if let (true, Some(rows)) = (page, answer["rows"].as_array_mut()) {
            let [lost, app] = self.1.get();
            rows.retain(|row| row[1] != lost);
            self.0.execute_batch(app).map_err(words)?;
        }
        Ok((true, answer))
    }
}

/// A file and a service in step, 1,000 notes in each, read in pages.
struct Pair {
    folder: PathBuf,
    file: LocalFile,
    service: HttpSql,
    meanwhile: Meanwhile,
    options: Options,
}

const ENGINES: [Engine; 2] = [Engine::S50, Engine::TwoJzGte];

impl Pair {
    fn new(name: &str, engine: Engine) -> Result<Self, Box<dyn std::error::Error>> {
        let folder =
            std::env::temp_dir().join(format!("smugglr-{name}-{engine:?}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&folder);
        std::fs::create_dir_all(&folder)?;
        let notes = "CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT, at TEXT); \
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1000) \
             INSERT INTO notes SELECT printf('n%04d', i), 'old', '2026-01-01' FROM n;";
        Connection::open(folder.join("file.db"))?.execute_batch(notes)?;
        let database = Connection::open(folder.join("service.db"))?;
        database.execute_batch(notes)?;
        let meanwhile = Meanwhile::default();
        let service = Box::new(Service(database, Rc::clone(&meanwhile)));
        let mut pair = Self {
            file: LocalFile::open(folder.join("file.db"))?,
            service: HttpSql::through("http://pages.example/", service).max_answer(Some(20_000)),
            meanwhile,
            options: Options {
                config_dir: Some(folder.join("config")),
                engine,
                steering: Steering {
                    all: Some("at".to_owned()),
                    ..Steering::default()
                },
                ..Options::default()
            },
            folder,
        };
        pair.sync()?;
        Ok(pair)
    }

    fn sync(&mut self) -> Result<String, super::Error> {
        sync(&mut self.file, &mut self.service, &self.options).map(|record| record.to_string())
    }

    /// Runs `sql` in the file or the service.
    fn sql(&self, place: &str, sql: &str) -> rusqlite::Result<()> {
        Connection::open(self.folder.join(place))?.execute_batch(sql)
    }

    /// The one text `sql` selects there.
    fn held(&self, place: &str, sql: &str) -> rusqlite::Result<String> {
        Connection::open(self.folder.join(place))?.query_row(sql, [], |row| row.get(0))
    }
}

impl Drop for Pair {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.folder);
    }
}

const FROM_FILE: &str = "INSERT INTO notes VALUES ('x', 'file', '2026-06-01')";
const COUNT: &str = "SELECT count(*) || '' FROM notes WHERE body <> 'app'";

/// A page that loses a row stops the run, whether or not others write
/// meanwhile: the row is not deleted, and nothing is written.
#[test]
fn a_read_that_may_lack_a_row_stops_with_nothing_written() -> Tried {
    let app = "INSERT INTO notes SELECT 'a' || count(*), 'app', '2026-06-02' FROM notes";
    for engine in ENGINES {
        for (app, why) in [("", "gave 999"), (app, "others were adding")] {
            let mut pair = Pair::new("lost", engine)?;
            pair.sql("file.db", FROM_FILE)?;
            pair.meanwhile.set(["'n1000'", app]);
            let said = pair.sync().err().ok_or("it went on")?.to_string();
            assert!(said.contains("notes could not be read whole"), "{said}");
            assert!(said.contains(why), "{engine:?}: {said}");
            assert_eq!(pair.held("file.db", COUNT)?, "1001", "{engine:?}");
            assert_eq!(pair.held("service.db", COUNT)?, "1000", "{engine:?}");
        }
    }
    Ok(())
}

/// A row that fits no answer stops the run and is named, whichever place has
/// it, and nothing is written.
#[test]
fn a_row_that_fits_no_answer_stops_with_nothing_written() -> Tried {
    let large = "INSERT INTO notes VALUES ('big', printf('%.30000c', 'x'), '2026-06-01')";
    for engine in ENGINES {
        for place in ["file.db", "service.db"] {
            let mut pair = Pair::new("large", engine)?;
            pair.sql("file.db", FROM_FILE)?;
            pair.sql(place, large)?;
            let said = pair.sync().err().ok_or("it went on")?.to_string();
            assert!(
                said.contains("the row 'big' of notes does not fit"),
                "{said}"
            );
            let there = 1000 + u32::from(place == "service.db");
            assert_eq!(
                pair.held("service.db", COUNT)?,
                there.to_string(),
                "{place}"
            );
        }
    }
    Ok(())
}

/// A row the app edits after its page is read is not written over.
#[test]
fn a_row_changed_between_two_pages_is_never_written_over() -> Tried {
    for engine in ENGINES {
        let mut pair = Pair::new("changed", engine)?;
        let edit = "UPDATE notes SET body = 'file', at = '2026-02-02' WHERE id = 'n0001'";
        pair.sql("file.db", edit)?;
        let app = "UPDATE notes SET body = 'app', at = '2026-02-03' WHERE id = 'n0001'";
        pair.meanwhile.set(["", app]);
        let _ = pair.sync();
        let body = "SELECT body FROM notes WHERE id = 'n0001'";
        assert_eq!(pair.held("service.db", body)?, "app", "{engine:?}");
    }
    Ok(())
}

/// 2jz-gte's cursor never passes an edit its read missed: of two rows edited
/// after the first page, the one behind the read has the earlier date.
#[test]
fn a_cursor_never_passes_an_edit_the_pages_missed() -> Tried {
    let mut pair = Pair::new("cursor", Engine::TwoJzGte)?;
    let app = "UPDATE notes SET body = 'low', at = '2026-03-01' WHERE id = 'n0001'; \
         UPDATE notes SET body = 'high', at = '2026-03-05' WHERE id = 'n1000'";
    pair.meanwhile.set(["", app]);
    pair.sync()?;
    pair.meanwhile.set(["", ""]);
    pair.sync()?;
    let bodies = "SELECT group_concat(body) FROM notes WHERE id IN ('n0001', 'n1000')";
    assert_eq!(pair.held("file.db", bodies)?, "low,high");
    Ok(())
}
