// A tab's database with two stores on it: `todos`, a zustand store, and
// `notes`, a nanostores map, each a view on the table of its name.

import { bind } from '@smugglr/nanostores';
import { open } from '@smugglr/web';
import { smugglr } from '@smugglr/zustand';
import { allTasks, map } from 'nanostores';
import { createStore } from 'zustand/vanilla';

// Runs on each open(), on the tables it made the first time.
const SCHEMA = `
  CREATE TABLE IF NOT EXISTS todos (id TEXT PRIMARY KEY, owner TEXT NOT NULL, title TEXT NOT NULL, done INTEGER);
  CREATE TABLE IF NOT EXISTS notes (id TEXT PRIMARY KEY, owner TEXT NOT NULL, body TEXT);
`;

/**
 * Opens the tab's database and makes the stores, once each holds its table's
 * rows. `onError` hears each write the tab's database refuses.
 */
export async function start({ endpoint, session, onError = console.error }) {
  const tab = await open({
    endpoint,
    headers: { authorization: `Bearer ${session}` },
    schema: SCHEMA,
  });

  // The rows are state.todos, an object by key.
  const todos = createStore(
    smugglr(() => ({ todos: {} }), { tab, table: 'todos', collection: 'todos', onError }),
  );
  if (!todos.smugglr.hasHydrated()) {
    await new Promise((done) => todos.smugglr.onFinishHydration(done));
  }

  // The rows are the store's own keys. It loads them at its first listener.
  const notes = map({});
  bind(notes, { tab, table: 'notes', onError });
  notes.listen(() => {});
  await allTasks();

  return { tab, todos, notes };
}
