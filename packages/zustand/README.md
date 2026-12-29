# @smugglr/zustand

A zustand middleware that makes one collection of a store's state a view on a table of the tab's database, opened with [@smugglr/web](https://github.com/rafters-studio/smugglr/tree/main/packages/web#readme). The collection is an object with one item per row, keyed by the row's primary key.

## Install

```
pnpm add @smugglr/zustand @smugglr/web zustand
```

## Example

```js
import { open } from '@smugglr/web';
import { smugglr } from '@smugglr/zustand';
import { createStore } from 'zustand/vanilla';

const tab = await open({
  endpoint: '/endpoint',
  schema: 'CREATE TABLE IF NOT EXISTS todos (id TEXT PRIMARY KEY, title TEXT NOT NULL, done INTEGER)',
});

const store = createStore(
  smugglr(() => ({ todos: {} }), { tab, table: 'todos', collection: 'todos', onError: console.error }),
);

store.setState((state) => ({
  todos: { ...state.todos, t9: { id: 't9', title: 'tea', done: 0 } },
}));
```

The store loads the table's rows when it is created. An item the app sets is written as its row, and an item it removes is a deleted row. A write the tab refuses puts the item back and is given to `onError`. When a sync changes rows of the table, only those items are reloaded.

`store.smugglr.hasHydrated()` and `store.smugglr.onFinishHydration(listener)` say when the rows have loaded. Syncing is the tab's: call `tab.sync()`.

smugglr's README: https://github.com/rafters-studio/smugglr#readme
