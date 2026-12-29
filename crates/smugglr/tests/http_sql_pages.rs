//! A service whose answers carry less than its tables: each is read in pages
//! by its primary key and gives what one answer would (FR-SMUGGLR-071).

use std::cell::RefCell;
use std::path::PathBuf;
use std::rc::Rc;

use rusqlite::types::Value;
use rusqlite::{Connection, params_from_iter};
use serde_json::{Value as Json, json};
use smugglr::{Options, sync};
use smugglr_core::steering::{Moment, Steering};
use smugglr_place::{HttpSql, LocalFile, Place, Table, Transport};
use smugglr_sync::Engine;

type Failure = Box<dyn std::error::Error>;

/// What a service was asked.
type Log = Rc<RefCell<Vec<Asked>>>;

/// Asked before each request of a service, with the requests before it.
type Before = Rc<RefCell<Option<Box<dyn FnMut(&[Asked], &Connection)>>>>;

/// One request, and the bytes of its answer; `None` when it was refused for
/// them.
#[derive(Debug, Clone)]
struct Asked {
    request: String,
    bytes: Option<usize>,
}

/// What a service does to an answer before it gives it.
type Losing = Rc<RefCell<Option<Box<dyn FnMut(&str, &mut Json, &Connection)>>>>;

/// An HTTP-SQL service over a SQLite database that refuses an answer over
/// `most` bytes and declares `limit`.
struct Service {
    connection: Connection,
    most: usize,
    limit: Option<u64>,
    asked: Log,
    before: Before,
    losing: Losing,
}

impl std::fmt::Debug for Service {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "a service of {} bytes", self.most)
    }
}

impl Service {
    fn run(&self, statement: &Json) -> rusqlite::Result<Json> {
        let params = statement["params"].as_array().cloned().unwrap_or_default();
        let params = params.iter().map(|param| match param {
            Json::Number(n) => n.as_i64().map_or_else(
                || n.as_f64().map_or(Value::Null, Value::Real),
                Value::Integer,
            ),
            Json::String(text) => Value::Text(text.clone()),
            Json::Object(tagged) if tagged["$type"] == "bigint" => {
                Value::Integer(tagged["$value"].as_str().unwrap_or("").parse().unwrap_or(0))
            }
            Json::Object(tagged) => Value::Blob(
                smugglr_core::hex::unbase64(tagged["$value"].as_str().unwrap_or(""))
                    .unwrap_or_default(),
            ),
            _ => Value::Null,
        });
        let sql = statement["sql"].as_str().unwrap_or("");
        let mut prepared = self.connection.prepare(sql)?;
        let columns: Vec<String> = prepared.column_names().map(str::to_owned).collect();
        if columns.is_empty() {
            let wrote = prepared.execute(params_from_iter(params))?;
            return Ok(json!({"columns": [], "rows": [], "rowsAffected": wrote}));
        }
        let rows = prepared
            .query_map(params_from_iter(params), |row| {
                (0..columns.len())
                    .map(|i| {
                        Ok(match row.get(i)? {
                            Value::Integer(n) => json!(n),
                            Value::Text(text) => json!(text),
                            _ => Json::Null,
                        })
                    })
                    .collect::<rusqlite::Result<Vec<Json>>>()
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(json!({"columns": columns, "rows": rows, "rowsAffected": 0}))
    }
}

impl Transport for Service {
    fn send(&self, request: &Json) -> Result<(bool, Json), String> {
        if let Some(before) = self.before.borrow_mut().as_mut() {
            before(&self.asked.borrow(), &self.connection);
        }
        let mut answer = if let Some(batch) = request["batch"].as_array() {
            batch
                .iter()
                .map(|statement| self.run(statement))
                .collect::<rusqlite::Result<Vec<_>>>()
                .map(|results| json!({ "results": results }))
        } else {
            self.run(request)
        }
        .map_err(|err| format!("{err}: {request}"))?;
        if let (Some(losing), Some(sql)) =
            (self.losing.borrow_mut().as_mut(), request["sql"].as_str())
        {
            losing(sql, &mut answer, &self.connection);
        }
        let bytes = answer.to_string().len();
        let fits = bytes <= self.most;
        self.asked.borrow_mut().push(Asked {
            request: request.to_string(),
            bytes: fits.then_some(bytes),
        });
        Ok(if fits {
            (true, answer)
        } else {
            let error = json!({"code": "payload_too_large", "message": "too large"});
            (false, json!({ "error": error }))
        })
    }

    fn answer_limit(&self) -> Option<u64> {
        self.limit
    }
}

/// A service on a database of its own, what it was asked, and what runs
/// before it answers.
fn service(sql: &str, most: usize, limit: Option<u64>) -> Result<(HttpSql, Log, Before), Failure> {
    let (place, asked, before, _) = losing(sql, most, limit)?;
    Ok((place, asked, before))
}

/// The same, and what it does to its answers.
fn losing(
    sql: &str,
    most: usize,
    limit: Option<u64>,
) -> Result<(HttpSql, Log, Before, Losing), Failure> {
    let connection = Connection::open_in_memory()?;
    connection.execute_batch(sql)?;
    let (asked, before, losing) = (Log::default(), Before::default(), Losing::default());
    let service = Service {
        connection,
        most,
        limit,
        asked: Rc::clone(&asked),
        before: Rc::clone(&before),
        losing: Rc::clone(&losing),
    };
    let place = HttpSql::through("http://pages.example/", Box::new(service));
    Ok((place, asked, before, losing))
}

/// `INSERT` of `count` rows into notes, `values` made of the row's number `i`.
fn rows(count: u32, values: &str) -> String {
    format!(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {count}) \
         INSERT INTO notes SELECT {values} FROM n;"
    )
}

/// Everything the engines read of notes, in key order.
fn everything(place: &mut HttpSql) -> Result<Vec<String>, Failure> {
    let table: Table = place.tables()?.remove(0);
    let at = [table.columns[table.columns.len() - 1].clone()];
    let mut hashes = place.hashes(&table)?;
    hashes.sort();
    let keys: Vec<_> = hashes.iter().map(|(key, _)| key.clone()).collect();
    let from = Moment::read("'2026-06-01'", None).ok_or("no date")?;
    let mut late = place.hashes_from(&table, &at, from)?;
    late.sort();
    let mut values = place.values(&table, &at)?;
    values.sort();
    let mut read = place.rows(&table, &keys)?;
    read.sort();
    let mut all: Vec<String> = hashes.iter().map(|row| format!("{row:?}")).collect();
    all.extend(late.iter().map(|row| format!("{row:?}")));
    all.extend(values.iter().chain(&read).map(|row| format!("{row:?}")));
    Ok(all)
}

const STAMP: &str = "CASE i % 3 WHEN 0 THEN '2026-07-01' ELSE '2025-01-01' END";

/// Tables of each kind of key, and rows of one size and of many.
fn tables() -> Vec<(&'static str, String)> {
    let made = |name, shape: &str, count, values: &str| {
        let shape = format!("CREATE TABLE notes ({shape});");
        (
            name,
            format!("{shape} {}", rows(count, &values.replace("AT", STAMP))),
        )
    };
    vec![
        made(
            "text",
            "id TEXT PRIMARY KEY, at TEXT",
            3000,
            "'it''s ' || i, AT",
        ),
        made(
            "integer",
            "id INTEGER PRIMARY KEY, at TEXT",
            3000,
            "i * 3000000000000000, AT",
        ),
        made(
            "real and blob",
            "id PRIMARY KEY, at TEXT",
            3000,
            "CASE i % 4 WHEN 0 THEN i / 7.0 WHEN 1 THEN -i WHEN 2 THEN 't' || i ELSE CAST('b' || i AS BLOB) END, AT",
        ),
        made(
            "composite",
            "a TEXT, b INTEGER, body TEXT, at TEXT, PRIMARY KEY (b, a)",
            3000,
            "'a' || i, i % 3, 'line' || char(10) || '\"' || i, AT",
        ),
        made(
            "nocase",
            "id TEXT COLLATE NOCASE PRIMARY KEY, at TEXT",
            3000,
            "CASE i % 2 WHEN 0 THEN 'A' ELSE 'b' END || i, AT",
        ),
        made(
            "null in the key",
            "a TEXT, b TEXT, at TEXT, PRIMARY KEY (a, b)",
            3000,
            "CASE WHEN i % 5 THEN 'a' || i % 7 END, CASE WHEN i % 700 THEN 'b' || i END, AT",
        ),
        // Small rows, then ones a page of small ones does not carry.
        made(
            "of many sizes",
            "id INTEGER PRIMARY KEY, body TEXT, at TEXT",
            1500,
            "i, printf('%.*c', CASE WHEN i > 700 AND i % 50 = 0 THEN 9000 ELSE i % 20 END, 'x'), AT",
        ),
    ]
}

#[test]
fn a_table_read_in_pages_is_the_table_read_in_one_answer() -> Result<(), Failure> {
    for (name, sql) in tables() {
        let (mut whole, asked, _) = service(&sql, usize::MAX, None)?;
        let want = everything(&mut whole)?;
        assert!(want.len() > 3000, "{name}");
        // The tables' names, columns and key's index, then one request each
        // for the hashes, the steering column's index and rows from a moment,
        // its values, and the rows by key.
        let reads = asked
            .borrow()
            .iter()
            .filter(|a| !a.request.contains("pragma_"))
            .count();
        assert_eq!(reads, 5, "{name}: {:?}", asked.borrow());

        // The service's own limit; more than it declares; and one it never
        // said, or only the config did.
        for (most, limit, set) in [
            (20_000, Some(20_000), None),
            (20_000, Some(1_000_000), None),
            (20_000, None, None),
            (usize::MAX, None, Some(20_000)),
            (usize::MAX, Some(1_000_000), Some(20_000)),
        ] {
            let case = format!("{name}, {most}, {limit:?}, {set:?}");
            let (place, asked, _) = service(&sql, most, limit)?;
            let mut place = place.max_answer(set);
            assert!(everything(&mut place)? == want, "{case}");
            let asked = asked.borrow();
            let refused = asked.iter().filter(|a| a.bytes.is_none()).count();
            let largest = asked.iter().filter_map(|a| a.bytes).max().unwrap_or(0);
            assert!((2_000..=20_000).contains(&largest), "{case}: {largest}");
            assert_eq!(refused > 0, set.is_none(), "{case}");
            assert!(asked.len() < 500, "{case}: {} requests", asked.len());
        }
    }
    Ok(())
}

/// A table that fits is read in one request, in the statement as it was, when
/// the service has a limit, and in one when the config sets it.
#[test]
fn a_table_that_fits_one_answer_is_read_in_one_request() -> Result<(), Failure> {
    let sql = format!(
        "CREATE TABLE notes (id TEXT PRIMARY KEY, at TEXT); {}",
        rows(100, "'n' || i, ''")
    );
    for set in [None, Some(20_000)] {
        let (place, asked, _) = service(&sql, 20_000, Some(20_000))?;
        let mut place = place.max_answer(set);
        let table = place.tables()?.remove(0);
        asked.borrow_mut().clear();
        assert_eq!(place.hashes(&table)?.len(), 100);
        assert_eq!(asked.borrow().len(), 1, "{set:?}: {:?}", asked.borrow());
        let paged = asked.borrow()[0].request.contains("LIMIT");
        assert!(!paged, "{set:?}: {:?}", asked.borrow());
    }
    Ok(())
}

/// An index on the key answers each page, both of its columns compared.
#[test]
fn a_page_of_a_composite_key_is_found_by_its_index() -> Result<(), Failure> {
    let sql = format!(
        "CREATE TABLE notes (a TEXT, b INTEGER, PRIMARY KEY (a, b)); {}",
        rows(3000, "'a', i")
    );
    let (mut place, asked, _) = service(&sql, 20_000, Some(20_000))?;
    let table = place.tables()?.remove(0);
    place.hashes(&table)?;
    let asked = asked.borrow();
    let page = asked.iter().rfind(|a| a.request.contains("LIMIT"));
    let page: Json = serde_json::from_str(&page.ok_or("no page")?.request)?;
    let connection = Connection::open_in_memory()?;
    connection.execute_batch(&sql)?;
    let sql = format!("EXPLAIN QUERY PLAN {}", page["sql"].as_str().unwrap_or(""));
    let plan: Vec<String> = connection
        .prepare(&sql)?
        .query_map(["a", "1"], |row| row.get(3))?
        .collect::<Result<_, _>>()?;
    assert!(plan[0].contains("((a,b)>(?,?))"), "{plan:?}");
    Ok(())
}

/// A folder of its own, and a file in it running `sql`.
fn file(name: &str, sql: &str) -> Result<(PathBuf, LocalFile), Failure> {
    let folder = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "pages-{}-{}",
        name.replace(' ', "-"),
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&folder);
    std::fs::create_dir_all(&folder)?;
    Connection::open(folder.join("file.db"))?.execute_batch(sql)?;
    let file = LocalFile::open(folder.join("file.db"))?;
    Ok((folder, file))
}

fn options(folder: &std::path::Path, engine: Engine) -> Options {
    Options {
        config_dir: Some(folder.join("config")),
        engine,
        steering: Steering {
            all: Some("at".to_owned()),
            ..Steering::default()
        },
        ..Options::default()
    }
}

const ENGINES: [(&str, Engine); 2] = [("s50", Engine::S50), ("2jz-gte", Engine::TwoJzGte)];

/// The record of a sync each way, and of the next, is the same in pages.
#[test]
fn a_sync_in_pages_gives_the_same_record() -> Result<(), Failure> {
    let shape = "CREATE TABLE notes (a TEXT, b INTEGER, body TEXT, at TEXT, PRIMARY KEY (a, b));";
    let there = format!(
        "{shape} {}",
        rows(2000, "'a' || i % 9, i, 'body', '2026-01-01'")
    );
    let here = format!(
        "{shape} {} UPDATE notes SET body = 'edited', at = '2026-02-02' WHERE b % 100 = 0; \
         INSERT INTO notes VALUES ('here', 1, 'new', '2026-02-02');",
        rows(1500, "'a' || i % 9, i, 'body', '2026-01-01'")
    );
    for (name, engine) in ENGINES {
        let mut said = Vec::new();
        for most in [usize::MAX, 20_000] {
            let (folder, mut file) = file(&format!("record {name} {most}"), &here)?;
            let (mut place, _, _) = service(&there, most, Some(20_000))?;
            let mut options = options(&folder, engine);
            options.sync_mode = smugglr_core::plan::SyncMode::Target;
            let first = sync(&mut file, &mut place, &options)?;
            let again = sync(&mut file, &mut place, &options)?;
            assert!(first.to_string().contains("done"), "{first}");
            said.push((first.json(), again.json()));
            let table = place.tables()?.remove(0);
            let sorted = |mut hashes: Vec<_>| {
                hashes.sort();
                hashes
            };
            assert_eq!(
                sorted(file.hashes(&table)?),
                sorted(place.hashes(&table)?),
                "{name}, {most}"
            );
            drop(file);
            let _ = std::fs::remove_dir_all(&folder);
        }
        assert_eq!(said[0], said[1], "{name}");
    }
    Ok(())
}

/// A row no answer carries is refused and named, though each value in it is
/// one the service could give, and every other row moves.
#[test]
fn a_row_that_fits_no_answer_is_refused_and_named() -> Result<(), Failure> {
    let shape = "CREATE TABLE notes (id TEXT PRIMARY KEY, a TEXT, b TEXT, at TEXT);";
    let sql = format!(
        "{shape} {} INSERT INTO notes VALUES \
         ('n5x', printf('%.12000c', 'x'), printf('%.11000c', 'y'), '2026-01-01');",
        rows(900, "'n' || i, 'a', 'b', '2026-01-01'")
    );
    for (name, engine) in ENGINES {
        for (most, limit, set) in [
            (20_000, Some(20_000), None),
            (20_000, Some(1_000_000), None),
            (usize::MAX, None, Some(20_000)),
        ] {
            let case = format!("{name}, {most}, {limit:?}, {set:?}");
            let (folder, mut file) = file("refused", shape)?;
            let (place, _, _) = service(&sql, most, limit)?;
            let mut place = place.max_answer(set);
            let record = sync(&mut place, &mut file, &options(&folder, engine))?;
            let named: Vec<String> = record.refused.iter().map(ToString::to_string).collect();
            let limit = set.or(limit).unwrap_or(0);
            assert_eq!(
                named,
                [format!(
                    "refused: notes n5x: the row, with a value of 12000 bytes in a, does not fit \
                     one answer, at most {limit} bytes from http://pages.example/"
                )],
                "{case}"
            );
            assert_eq!(record.refused[0].column, "a", "{case}");
            // Its date is still read, so the table keeps its cursor.
            assert!(record.read_whole.is_empty(), "{case}: {record}");
            let held: u32 = Connection::open(folder.join("file.db"))?.query_row(
                "SELECT count(*) FROM notes",
                [],
                |row| row.get(0),
            )?;
            assert_eq!(held, 900, "{case}");
            drop(file);
            let _ = std::fs::remove_dir_all(&folder);
        }
    }
    Ok(())
}

/// Rows the service changes between two pages, one already read and one not
/// yet, and one between the last page and the write, keep what they were
/// changed to.
#[test]
fn a_row_changed_between_two_pages_is_never_written_over() -> Result<(), Failure> {
    let shape = "CREATE TABLE notes (id INTEGER, body TEXT, at TEXT, PRIMARY KEY (id));";
    let all = format!("{shape} {}", rows(2000, "i, 'old', '2026-01-01'"));
    for (name, engine) in ENGINES {
        let (folder, mut file) = file(&format!("changed {name}"), &all)?;
        let (mut place, asked, before) = service(&all, 20_000, Some(20_000))?;
        let options = options(&folder, engine);
        // In step, and then each of these rows is edited in the file.
        sync(&mut file, &mut place, &options)?;
        Connection::open(folder.join("file.db"))?.execute_batch(
            "UPDATE notes SET body = 'file', at = '2026-02-02' WHERE id IN (1, 2, 2000)",
        )?;
        if engine == Engine::TwoJzGte {
            // Its first read is again of every row.
            std::fs::remove_file(folder.join("config/config.toml"))?;
        }
        asked.borrow_mut().clear();
        let mut step = 0;
        *before.borrow_mut() = Some(Box::new(move |asked, connection| {
            let page = |a: &&Asked| a.request.contains("LIMIT") && a.bytes.is_some();
            // The pages of whole rows, not of the steering column alone.
            let pages = asked
                .iter()
                .filter(page)
                .filter(|a| a.request.contains("body"));
            let edit = |id: u32| {
                let sql =
                    format!("UPDATE notes SET body = 'app', at = '2026-03-03' WHERE id = {id}");
                connection.execute_batch(&sql).unwrap_or(());
            };
            if step == 0 && pages.count() == 1 {
                edit(1);
                edit(1999);
                step = 1;
            } else if step == 1
                && asked
                    .last()
                    .is_some_and(|a| a.request.contains("\"atomic\":false"))
            {
                // The write has read the row it is about to write over.
                edit(2);
                step = 2;
            }
        }));
        sync(&mut file, &mut place, &options)?;
        assert!(
            asked.borrow().iter().any(|a| a.request.contains("UPDATE")),
            "{name}"
        );
        *before.borrow_mut() = None;
        let table = place.tables()?.remove(0);
        let keys: Vec<_> = ["1", "2", "1999", "2000"]
            .map(|id| vec![id.to_owned()])
            .to_vec();
        let held: Vec<String> = place
            .rows(&table, &keys)?
            .into_iter()
            .map(|mut row| row.remove(1))
            .collect();
        assert_eq!(held, ["'app'", "'app'", "'app'", "'file'"], "{name}");
        drop(file);
        let _ = std::fs::remove_dir_all(&folder);
    }
    Ok(())
}

/// A page that loses a row deletes nothing: the count of the rows says one is
/// missing, and when others write meanwhile, so that no count can, the row is
/// looked up before it is taken for deleted. The same run, losing nothing,
/// carries a real delete.
#[test]
fn a_row_a_page_loses_is_never_deleted_elsewhere() -> Result<(), Failure> {
    let shape = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, at TEXT);";
    let all = format!("{shape} {}", rows(2000, "i, 'body', '2026-01-01'"));
    for (name, engine) in ENGINES {
        for others in [None, Some("INSERT"), Some("DELETE")] {
            let case = format!("{name}, others {others:?}");
            let (folder, mut file) = file("lost", &all)?;
            let (mut place, _, _, losing) = losing(&all, 20_000, Some(20_000))?;
            let options = options(&folder, engine);
            sync(&mut file, &mut place, &options)?;
            if engine == Engine::TwoJzGte {
                std::fs::remove_file(folder.join("config/config.toml"))?;
            }
            let mut wrote = 5000;
            *losing.borrow_mut() = Some(Box::new(move |sql, answer, connection| {
                if !sql.contains("LIMIT") {
                    return;
                }
                if let Some(rows) = answer["rows"].as_array_mut() {
                    rows.retain(|row| row[0] != "1000");
                }
                // One more row or one less behind each page read.
                let sql = match others {
                    Some("INSERT") => format!("INSERT INTO notes VALUES (-{wrote}, 'app', '2025')"),
                    Some(_) => format!("DELETE FROM notes WHERE id = {}", wrote - 4999),
                    None => return,
                };
                wrote += 1;
                connection.execute_batch(&sql).unwrap_or(());
            }));
            let ran = sync(&mut file, &mut place, &options).map(|record| record.to_string());
            if engine == Engine::S50 {
                assert!(ran.is_err(), "{case}: {ran:?}");
            }
            let held = |sql: &str| -> rusqlite::Result<u32> {
                Connection::open(folder.join("file.db"))?.query_row(sql, [], |row| row.get(0))
            };
            assert_eq!(
                held("SELECT count(*) FROM notes WHERE id > 0")?,
                2000,
                "{case}"
            );
            // Nothing lost: a delete by the app is still carried.
            *losing.borrow_mut() = None;
            if engine == Engine::S50 && others == Some("DELETE") {
                sync(&mut file, &mut place, &options)?;
                assert_eq!(
                    held("SELECT count(*) FROM notes WHERE id = 1")?,
                    0,
                    "{case}"
                );
                assert_eq!(
                    held("SELECT count(*) FROM notes WHERE id = 1000")?,
                    1,
                    "{case}"
                );
            }
            drop(file);
            let _ = std::fs::remove_dir_all(&folder);
        }
    }
    Ok(())
}

/// A key SQLite's `quote()` cuts short names no row to go on from: the read
/// ends in an error, whether its row fits a page or not.
#[test]
fn a_key_a_page_cannot_go_on_from_is_an_error() -> Result<(), Failure> {
    for size in [5, 30_000] {
        let sql = format!(
            "CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT); {} \
             INSERT INTO notes SELECT 'n5' || char(0) || i, printf('%.{size}c', 'x') FROM \
             (SELECT 1 AS i UNION SELECT 2 UNION SELECT 3);",
            rows(1200, "'n' || i, 'a'")
        );
        for set in [None, Some(20_000)] {
            let (place, asked, before) = service(&sql, 20_000, Some(20_000))?;
            let mut place = place.max_answer(set);
            // Never without end.
            *before.borrow_mut() = Some(Box::new(|asked, _| assert!(asked.len() < 2_000)));
            let table = place.tables()?.remove(0);
            match place.hashes(&table) {
                // Each row given, when the page went on past them.
                Ok(hashes) => assert_eq!(hashes.len(), 1203, "{size}, {set:?}"),
                Err(err) => assert!(err.to_string().contains("notes"), "{err}"),
            }
            if size > 5 {
                assert!(place.hashes(&table).is_err(), "{size}, {set:?}");
            }
            drop(asked);
        }
    }
    Ok(())
}

/// `stash` never signs a row it could not read as if it were one: it stops
/// and names the row. A row a page lost is not stashed as deleted.
#[test]
fn a_stash_holds_no_row_it_could_not_read() -> Result<(), Failure> {
    let sql = format!(
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT); {}",
        rows(1200, "i, 'body'")
    );
    let folder = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("pages-stash-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&folder);
    let settings = smugglr_multi::Settings {
        store: std::sync::Arc::new(smugglr_memory::Files::new(&folder)),
        key: [7; 32],
        node: "server".to_owned(),
        targets: vec!["tab".to_owned()],
        graveyard: 43_200,
        now: 1_800_000_000,
        sync_mode: smugglr_core::plan::SyncMode::Stop,
        steering: Steering::default(),
        ignore: Vec::new(),
    };
    let (mut place, _, before, losing) = losing(&sql, 20_000, Some(20_000))?;
    let blob = smugglr_multi::stash(&mut place, &settings, false, |_| Ok(()))?;
    assert_eq!(blob.changes.len(), 1200);
    // Others write, so the count says nothing of the row a page loses.
    let mut id = 0;
    *losing.borrow_mut() = Some(Box::new(move |sql, answer, connection| {
        if let (true, Some(rows)) = (sql.contains("LIMIT"), answer["rows"].as_array_mut()) {
            rows.retain(|row| row[0] != "1000");
            id -= 1;
            let sql = format!("INSERT INTO notes VALUES ({id}, 'app')");
            connection.execute_batch(&sql).unwrap_or(());
        }
    }));
    let lost = smugglr_multi::stash(&mut place, &settings, false, |_| Ok(()));
    assert!(
        matches!(&lost, Err(err) if err.to_string().contains("notes holds the row 1000")),
        "{:?}",
        lost.map(|blob| blob.changes.len())
    );
    *losing.borrow_mut() = None;
    *before.borrow_mut() = Some(Box::new(|_, connection| {
        let sql = "INSERT OR IGNORE INTO notes VALUES (9000, printf('%.30000c', 'x'))";
        connection.execute_batch(sql).unwrap_or(());
    }));
    let large = smugglr_multi::stash(&mut place, &settings, false, |_| Ok(()));
    assert!(
        matches!(&large, Err(err) if err.to_string().contains("the row 9000 of notes does not fit")),
        "{:?}",
        large.map(|blob| blob.changes.len())
    );
    let _ = std::fs::remove_dir_all(&folder);
    Ok(())
}

/// With a cursor held, a row edited behind the page being read, and stamped
/// before one read after it, is still found: the cursor is never past an edit
/// the run did not read.
#[test]
fn a_cursor_read_in_pages_is_never_past_an_edit_it_missed() -> Result<(), Failure> {
    let shape = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, at TEXT);";
    let all = format!("{shape} {}", rows(2000, "i, 'old', '2026-01-01'"));
    let (folder, mut file) = file("cursor", &all)?;
    let (mut place, asked, before) = service(&all, 20_000, Some(20_000))?;
    let options = options(&folder, Engine::TwoJzGte);
    sync(&mut file, &mut place, &options)?;
    // Every row is at the cursor, in step, and more than one answer carries.
    let once = Rc::new(RefCell::new(false));
    let edited = Rc::clone(&once);
    *before.borrow_mut() = Some(Box::new(move |asked, connection| {
        let paged = asked
            .last()
            .is_some_and(|a| a.request.contains("LIMIT") && a.bytes.is_some());
        if paged && !*edited.borrow() {
            let sql = "UPDATE notes SET body = 'low', at = '2026-03-01' WHERE id = 1; \
                 UPDATE notes SET body = 'high', at = '2026-03-05' WHERE id = 2000";
            connection.execute_batch(sql).unwrap_or(());
            *edited.borrow_mut() = true;
        }
    }));
    asked.borrow_mut().clear();
    sync(&mut file, &mut place, &options)?;
    assert!(*once.borrow(), "the read was not in pages");
    sync(&mut file, &mut place, &options)?;
    let held: Vec<String> = Connection::open(folder.join("file.db"))?
        .prepare("SELECT body FROM notes WHERE id IN (1, 2, 2000) ORDER BY id")?
        .query_map([], |row| row.get(0))?
        .collect::<Result<_, _>>()?;
    assert_eq!(held, ["low", "old", "high"]);
    drop(file);
    let _ = std::fs::remove_dir_all(&folder);
    Ok(())
}

/// A row without all of its columns is an error, never a row.
#[test]
fn a_row_without_all_of_its_columns_is_an_error() -> Result<(), Failure> {
    let sql = format!(
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT); {}",
        rows(9, "i, 'a'")
    );
    let (mut place, _, _, losing) = losing(&sql, usize::MAX, None)?;
    let table = place.tables()?.remove(0);
    *losing.borrow_mut() = Some(Box::new(|_, answer, _| {
        if let Some(row) = answer["rows"][3].as_array_mut() {
            row.clear();
        }
    }));
    assert!(place.hashes(&table).is_err());
    Ok(())
}
