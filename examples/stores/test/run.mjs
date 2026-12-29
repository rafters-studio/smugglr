// Keeps the example's two stores in step with hono-tab's Worker, run locally,
// in headless Chromium. Each check prints one line; any failure exits 1.
// ../../hono-tab/test/worker.mjs says what it needs.

import assert from 'node:assert/strict';
import { cpSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { start } from '../../hono-tab/test/worker.mjs';

const example = fileURLToPath(new URL('..', import.meta.url));

const worker = await start({
  schema: path.join(example, 'schema.sql'),
  rows: [
    "INSERT INTO sessions VALUES ('t-ada', 'ada')",
    "INSERT INTO todos VALUES ('k1', 'ada', 'milk', 0)",
    "INSERT INTO notes VALUES ('k1', 'ada', 'milk')",
  ].join(';'),
  layOut(assets) {
    for (const file of ['index.html', 'src']) {
      cpSync(path.join(example, file), path.join(assets, file), { recursive: true });
    }
    cpSync(path.join(example, '../hono-tab/test/public/_headers'), path.join(assets, '_headers'));
    for (const name of ['@smugglr/web', '@smugglr/zustand', '@smugglr/nanostores', 'nanostores', 'zustand']) {
      cpSync(path.join(example, 'node_modules', name), path.join(assets, 'npm', name), {
        recursive: true,
        dereference: true,
      });
    }
  },
});

// How the page reads, sets and removes a key of each store, and hears it change.
const STORES = {
  zustand: {
    table: 'todos',
    item: (id, title) => ({ id, owner: 'ada', title, done: 0 }),
    view: `({
      items: () => app.todos.getState().todos,
      set: (id, item) => app.todos.setState((state) => ({ todos: { ...state.todos, [id]: item } })),
      remove: (id) => app.todos.setState((state) => {
        const { [id]: _, ...todos } = state.todos;
        return { todos };
      }),
      heard: (listener) => app.todos.subscribe(listener),
    })`,
  },
  nanostores: {
    table: 'notes',
    item: (id, body) => ({ id, owner: 'ada', body }),
    view: `({
      items: () => app.notes.get(),
      set: (id, item) => app.notes.setKey(id, item),
      remove: (id) => app.notes.setKey(id, undefined),
      heard: (listener) => app.notes.listen(listener),
    })`,
  },
};

// The rows of `table` at the endpoint, as the store holds them: by key.
const atEndpoint = (table, item) =>
  Object.fromEntries(
    worker.sql(`SELECT id, ${table === 'todos' ? 'title' : 'body'} FROM ${table} ORDER BY id`)
      .map(([id, text]) => [id, item(id, text)]),
  );

try {
  const page = await worker.page();
  const loaded = () => page.waitForFunction(() => window.app !== undefined);
  await loaded();

  for (const [name, { table, item, view }] of Object.entries(STORES)) {
    const items = () => page.evaluate(`${view}.items()`);

    await worker.check(`${name}: a row the endpoint has appears in the store after a sync`, async () => {
      assert.deepEqual(await items(), { k1: item('k1', 'milk') });
      const row = Object.values(item('k2', 'bread')).map((value) => (typeof value === 'string' ? `'${value}'` : value));
      worker.sql(`INSERT INTO ${table} VALUES (${row.join(', ')})`);
      const status = await page.evaluate(`(async () => {
        const store = ${view};
        const came = new Promise((done) => store.heard(() => store.items().k2 && done()));
        const { status } = await app.tab.sync();
        await came;
        return status;
      })()`);
      assert.equal(status, 'done');
      assert.deepEqual(await items(), { k1: item('k1', 'milk'), k2: item('k2', 'bread') });
    });

    // The store writes to the tab's database as it changes, before the sync.
    await worker.check(`${name}: an item set in the store is a row at the endpoint after a sync`, async () => {
      const status = await page.evaluate(`(async () => {
        ${view}.set('k9', ${JSON.stringify(item('k9', 'tea'))});
        return (await app.tab.sync()).status;
      })()`);
      assert.equal(status, 'done');
      assert.deepEqual(atEndpoint(table, item).k9, item('k9', 'tea'));
    });

    await worker.check(`${name}: a key removed from the store deletes its row at the endpoint`, async () => {
      const status = await page.evaluate(`(async () => {
        ${view}.remove('k1');
        return (await app.tab.sync()).status;
      })()`);
      assert.equal(status, 'done');
      assert.deepEqual(Object.keys(atEndpoint(table, item)), ['k2', 'k9']);
    });

    await worker.check(`${name}: the set and the removal hold after the page is loaded again`, async () => {
      await page.reload();
      await loaded();
      const want = { k2: item('k2', 'bread'), k9: item('k9', 'tea') };
      assert.deepEqual(await items(), want, 'the store');
      assert.equal(await page.evaluate(async () => (await window.app.tab.sync()).status), 'done');
      assert.deepEqual(await items(), want, 'the store after a sync');
      assert.deepEqual(atEndpoint(table, item), want, 'the endpoint');
      assert.deepEqual(await page.evaluate(() => window.errors), []);
    });
  }
} finally {
  await worker.stop();
}
process.exit(worker.failed() ? 1 : 0);
