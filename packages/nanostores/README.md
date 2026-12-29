# @smugglr/nanostores

Makes a nanostores map store a view on a table of the tab's database, opened with [@smugglr/web](https://github.com/rafters-studio/smugglr/tree/main/packages/web#readme). The store has one key per row, the row's primary key.

## Install

```
pnpm add @smugglr/nanostores @smugglr/web nanostores
```

## Example

```js
import { open } from '@smugglr/web';
import { bind } from '@smugglr/nanostores';
import { map } from 'nanostores';

const tab = await open({
  endpoint: '/endpoint',
  schema: 'CREATE TABLE IF NOT EXISTS todos (id TEXT PRIMARY KEY, title TEXT NOT NULL, done INTEGER)',
});

const store = map({});
bind(store, { tab, table: 'todos', onError: console.error });

store.listen((todos) => console.log(todos));
store.setKey('t9', { id: 't9', title: 'tea', done: 0 });
```

The store loads the table's rows when it gets its first listener, as a nanostores task, so `allTasks()` waits for them. A key the app sets is written as its row, and a key it sets to `undefined` is a deleted row. A write the tab refuses puts the key back and is given to `onError`. When a sync changes rows of the table, only those keys are reloaded.

Syncing is the tab's: call `tab.sync()`.

smugglr's README: https://github.com/rafters-studio/smugglr#readme
