# @smugglr/web

The smugglr engine in a browser tab. `open()` gives a tab its own SQLite database, kept in the browser's origin private file system, and syncs it with an endpoint your app names. The app reads and writes the database with SQL.

## Install

```
pnpm add @smugglr/web
```

The package holds the engine and SQLite, both compiled to WebAssembly.

## Example

```js
import { open } from '@smugglr/web';

const tab = await open({
  endpoint: '/endpoint',
  schema: 'CREATE TABLE IF NOT EXISTS todos (id TEXT PRIMARY KEY, title TEXT NOT NULL, done INTEGER)',
});

await tab.exec('INSERT OR REPLACE INTO todos VALUES (?, ?, ?)', ['t9', 'tea', 0]);
const rows = await tab.query('SELECT title FROM todos ORDER BY id');
const record = await tab.sync();
```

The database is still there on the next page load, and `schema` runs on each `open()`, so write it to be run again, with `CREATE TABLE IF NOT EXISTS`.

The first `open()` runs a first sync, which fills the tab with the endpoint's rows. After that nothing syncs until the app calls `sync()`. It returns a record of what moved, and its `status` is `done` when the run finished.

## What it needs

- A cross-origin isolated page, which SQLite's storage in the browser needs. Serve it with `Cross-Origin-Opener-Policy: same-origin` and `Cross-Origin-Embedder-Policy: require-corp`.
- An endpoint, which is the app's to write: smugglr ships no server. [hono-tab](https://github.com/rafters-studio/smugglr/tree/main/examples/hono-tab#readme) is one on Cloudflare Workers.

## With a store

[@smugglr/zustand](https://github.com/rafters-studio/smugglr/tree/main/packages/zustand#readme) and [@smugglr/nanostores](https://github.com/rafters-studio/smugglr/tree/main/packages/nanostores#readme) make a store a view on a table of the tab's database.

smugglr's README: https://github.com/rafters-studio/smugglr#readme
