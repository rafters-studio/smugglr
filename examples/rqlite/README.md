# rqlite

A shop on a laptop, in a SQLite file, kept in step with an rqlite database. Its
tables are `../libsql/schema.sql` and its rows `../libsql/shop.sql`: the same
shop as the libSQL example's.

## Sync it

smugglr moves rows and never creates a table, so the database needs the tables
of `schema.sql` first. rqlite's own shell runs its statements.

```sh
sqlite3 shop.db < ../libsql/schema.sql
sqlite3 shop.db < ../libsql/shop.sql
export RQLITE_AUTH=ada:...
smugglr sync shop.db rqlite://db.example.com:4001
```

`RQLITE_AUTH` is a name and password, as `name:password`. It is read at each
run, and smugglr neither prints it nor saves it. A cluster that asks for none
needs none set. A node without TLS is `rqlite://127.0.0.1:4001?tls=0`.

Pick one node, or one host name for the cluster, and use it every time: each
read is answered by the leader, with every write made before it, whichever node
you name. smugglr knows a database by its address, so under another one the next
run is a first sync, which sees no deletes and brings deleted rows back.

## Test it

`pnpm test` tells the shop's story, `../libsql/test/story.mjs`, with the binary
built from this repository, which needs Rust's `cargo`:

```sh
pnpm vendor
pnpm install
pnpm test
```

`pnpm vendor` downloads the rqlite server the story runs against, 10.6.6 for
Linux, and checks its sha256. On a Mac the story uses the `rqlited` on the PATH, from `brew install rqlite`.
