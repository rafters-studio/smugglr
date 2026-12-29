//! The npm packages a release publishes (#738, #747): smugglr,
//! @smugglr/zustand and @smugglr/nanostores, as an app that installs their
//! packed tarballs gets them.

use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::{Value as Json, json};

use crate::tab::{Web, package, packed, pnpm};

const NAMES: [&str; 3] = ["web", "zustand", "nanostores"];

/// The table each README's example uses.
const TODOS: &str =
    "CREATE TABLE IF NOT EXISTS todos (id TEXT PRIMARY KEY, title TEXT NOT NULL, done INTEGER)";

/// The app's page: an import map for each package, and the
/// `process.env.NODE_ENV` nanostores reads, as an app's bundler gives them.
const PAGE: &str = r#"<!doctype html>
<title>an app</title>
<script>globalThis.process = { env: { NODE_ENV: 'development' } };</script>
<script type="importmap">
{ "imports": {
  "smugglr": "./node_modules/smugglr/src/index.js",
  "@smugglr/zustand": "./node_modules/@smugglr/zustand/src/index.js",
  "@smugglr/nanostores": "./node_modules/@smugglr/nanostores/src/index.js",
  "zustand/vanilla": "./node_modules/zustand/esm/vanilla.mjs",
  "nanostores": "./node_modules/nanostores/index.js"
} }
</script>
"#;

fn manifest(name: &str) -> Result<Json, String> {
    let file = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../packages")
        .join(name)
        .join("package.json");
    let text = std::fs::read_to_string(file).map_err(|err| err.to_string())?;
    serde_json::from_str(&text).map_err(|err| err.to_string())
}

/// Every package has the version in `[workspace.package]`, which this crate
/// takes as its own.
#[test]
fn npm_packages_have_the_workspace_version() -> Result<(), String> {
    for name in NAMES {
        let version = &manifest(name)?["version"];
        if version != &json!(env!("CARGO_PKG_VERSION")) {
            return Err(format!(
                "{} is {version}, the workspace {}",
                package(name),
                env!("CARGO_PKG_VERSION")
            ));
        }
    }
    Ok(())
}

#[test]
fn npm_packages_can_be_published() -> Result<(), String> {
    for name in NAMES {
        let manifest = manifest(name)?;
        if manifest["name"] != json!(package(name))
            || manifest.get("private").is_some()
            || manifest["publishConfig"]["access"] != json!("public")
            || manifest["repository"]["url"]
                != json!(concat!("git+", env!("CARGO_PKG_REPOSITORY"), ".git"))
        {
            return Err(format!("{}: {manifest}", package(name)));
        }
    }
    Ok(())
}

/// Installs the three tarballs in an app, beside zustand and nanostores at
/// the versions this repository tests with.
fn app(web: &Web) -> Result<PathBuf, String> {
    let app = web.folder()?.join("app");
    std::fs::create_dir_all(&app)
        .and_then(|()| std::fs::write(app.join("package.json"), r#"{ "private": true }"#))
        .and_then(|()| std::fs::write(app.join("index.html"), PAGE))
        .map_err(|err| err.to_string())?;
    let mut add = ["add", "--ignore-workspace", "--prefer-offline"]
        .map(str::to_owned)
        .to_vec();
    for name in NAMES {
        add.push(packed(name)?.display().to_string());
    }
    for library in ["zustand", "nanostores"] {
        let version = &manifest(library)?["devDependencies"][library];
        let version = version.as_str().ok_or("no version of the library")?;
        add.push(format!("{library}@{version}"));
    }
    let add: Vec<&str> = add.iter().map(String::as_str).collect();
    pnpm(&app, &add, &app.join("target"))?;
    web.app.set(app.clone());
    Ok(app)
}

/// Every file under `folder`, by its path in it.
fn files(folder: &Path, within: &str, into: &mut Vec<String>) -> Result<(), String> {
    for entry in std::fs::read_dir(folder).map_err(|err| err.to_string())? {
        let entry = entry.map_err(|err| err.to_string())?;
        let name = format!("{within}{}", entry.file_name().to_string_lossy());
        if entry.path().is_dir() {
            files(&entry.path(), &format!("{name}/"), into)?;
        } else {
            into.push(name);
        }
    }
    into.sort();
    Ok(())
}

/// The packed packages hold these files and no other, and each imports by its
/// name.
#[test]
fn packed_packages_hold_their_files_and_import() -> Result<(), String> {
    let web = Web::default();
    let app = app(&web)?;
    let bridge = [
        "LICENSE",
        "README.md",
        "package.json",
        "src/index.js",
        "src/table.js",
    ];
    // The engine's .d.ts files are made with it, by wasm-bindgen.
    let engine = [
        "LICENSE",
        "README.md",
        "package.json",
        "src/engine/smugglr_web.d.ts",
        "src/engine/smugglr_web.js",
        "src/engine/smugglr_web_bg.wasm",
        "src/engine/smugglr_web_bg.wasm.d.ts",
        "src/index.js",
        "src/sqlite/index.mjs",
        "src/sqlite/sqlite3-opfs-async-proxy.js",
        "src/sqlite/sqlite3.wasm",
        "src/worker.js",
        "src/workerd.js",
    ];
    for (name, want) in [
        ("web", &engine[..]),
        ("zustand", &bridge),
        ("nanostores", &bridge),
    ] {
        let mut held = Vec::new();
        files(&app.join("node_modules").join(package(name)), "", &mut held)?;
        if held != want {
            return Err(format!("{} holds {held:?}", package(name)));
        }
    }
    let output = Command::new("node")
        .current_dir(&app)
        .args([
            "--input-type=module",
            "-e",
            "import { open } from 'smugglr';
             import { rowHash } from 'smugglr/engine';
             import { smugglr } from '@smugglr/zustand';
             import { bind } from '@smugglr/nanostores';
             console.log(typeof open, typeof rowHash, typeof smugglr, typeof bind);",
        ])
        .output()
        .map_err(|err| format!("failed to start node: {err}"))?;
    let said = String::from_utf8_lossy(&output.stdout);
    if said.trim() == "function function function function" {
        Ok(())
    } else {
        Err(format!("{said}{}", String::from_utf8_lossy(&output.stderr)))
    }
}

/// Runs the example in the README of the installed `name`, as it is written,
/// in a tab of an app, and then `check`, which reads the example's names and
/// ends in what it found: `want`. It runs on a first page load, on a second
/// with the same storage, and in an empty storage, as a second browser has.
/// `check` syncs, so each finds the endpoint as the one before left it.
fn example(name: &str, check: &str, want: &Json) -> Result<(), String> {
    let web = Web::default();
    let app = app(&web)?;
    let readme = app.join(format!("node_modules/{}/README.md", package(name)));
    let readme = std::fs::read_to_string(readme)
        .map_err(|err| err.to_string())?
        .replace("\r\n", "\n");
    let code = readme
        .split_once("```js\n")
        .and_then(|(_, rest)| rest.split_once("```"))
        .map(|(code, _)| code)
        .ok_or("the README has no example")?;
    std::fs::write(
        app.join("example.js"),
        format!("{code}\nexport const found = await ({check})();\n"),
    )
    .map_err(|err| err.to_string())?;
    web.schema.set(TODOS.to_owned());
    web.start("INSERT INTO todos VALUES ('t1', 'milk', 0)")?;
    let browser = web.browser()?;
    for load in ["first load", "second load", "second browser"] {
        if load == "second browser" {
            browser.clear()?;
        }
        // What a bridge's onError hears goes to console.error.
        let got = browser
            .eval(
                0,
                "(async () => {
                   const errors = [];
                   console.error = (err) => errors.push(String(err));
                   const { found } = await import('/example.js');
                   return { found, errors };
                 })()",
            )
            .map_err(|err| format!("{load}: {err}"))?;
        if got != json!({"found": want, "errors": []}) {
            return Err(format!("{load}: the example gave {got}, not {want}"));
        }
        let there = web.endpoint_rows("todos")?;
        if there != json!([["'t1'", "'milk'"], ["'t9'", "'tea'"]]) {
            return Err(format!("{load}: the endpoint holds {there}"));
        }
        browser.close(0)?;
    }
    Ok(())
}

#[test]
fn the_web_readme_example_works_on_every_load() -> Result<(), String> {
    example(
        "web",
        "async () => [rows, record.status]",
        &json!([[["milk"], ["tea"]], "done"]),
    )
}

/// Waits until the tab's database and the store hold both rows, or 5 seconds,
/// reads the titles each holds, and syncs.
fn stored(items: &str) -> String {
    format!(
        "async () => {{
           const held = async () => [
             (await tab.query('SELECT title FROM todos ORDER BY id')).flat(),
             Object.values({items}).map((item) => item.title).sort(),
           ];
           for (let i = 0; i < 100 && (await held()).some((titles) => titles.length < 2); i++) {{
             await new Promise((done) => setTimeout(done, 50));
           }}
           return [...(await held()), (await tab.sync()).status];
         }}"
    )
}

#[test]
fn the_zustand_readme_example_works_on_every_load() -> Result<(), String> {
    example(
        "zustand",
        &stored("store.getState().todos"),
        &json!([["milk", "tea"], ["milk", "tea"], "done"]),
    )
}

#[test]
fn the_nanostores_readme_example_works_on_every_load() -> Result<(), String> {
    example(
        "nanostores",
        &stored("store.get()"),
        &json!([["milk", "tea"], ["milk", "tea"], "done"]),
    )
}
