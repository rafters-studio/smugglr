# stores

Two stores on one tab's database. `todos` is a zustand store and `notes` a
nanostores map, and each is a view on the table of its name. The tab syncs
with the Worker in [hono-tab](../hono-tab/README.md), so an item set in a
store reaches D1, and a row changed there reaches the store.

`src/stores.js` is the whole of it: `start()` opens the tab with
`@smugglr/web`, makes the two stores with `@smugglr/zustand` and
`@smugglr/nanostores`, and returns once each holds its table's rows.

## Install

An app installs `@smugglr/web` and the package for the store it uses:

```console
$ pnpm add @smugglr/web @smugglr/zustand zustand
```

```console
$ pnpm add @smugglr/web @smugglr/nanostores nanostores
```

This example itself runs against the packages packed from this repository; see
Run it locally.

## The stores

```js
const { tab, todos, notes } = await start({ endpoint: '/place', session });

todos.setState((state) => ({
  todos: { ...state.todos, k9: { id: 'k9', owner: 'ada', title: 'tea', done: 0 } },
}));
notes.setKey('k9', { id: 'k9', owner: 'ada', body: 'tea' });

await tab.sync();
```

A change to a store is written to the tab's database at once. It reaches the
endpoint when the app calls `tab.sync()`, and the rows that sync brings are in
the stores without the app reading them. Taking an item out of `state.todos`,
or setting a key of `notes` to `undefined`, deletes its row.

A table a store is bound to has a primary key of one column. `schema.sql` is
the tables at the endpoint, and `SCHEMA` in `src/stores.js` the tab's own. The
tab's runs on each `open()`, so it uses `CREATE TABLE IF NOT EXISTS`.
hono-tab's Worker answers for every table with an `owner` column, and refuses a
row whose owner is not the signed-in person.

## The page

`index.html` loads the packages by name through an import map, with no build
step. nanostores reads `process.env.NODE_ENV`, which a bundler replaces, so the
page sets it.

## Run it locally

```console
$ pnpm vendor
$ pnpm install
$ pnpm test
```

`pnpm vendor` gets hono-tab ready and packs `@smugglr/web`, `@smugglr/zustand`
and `@smugglr/nanostores` from this repository, which the example installs.
`pnpm test` runs hono-tab's Worker in `wrangler dev` with a local D1 and drives
the page in headless Chromium. It needs Playwright's Chromium, as
`@smugglr/web`'s own tests do.
