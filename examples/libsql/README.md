# libsql

A shop on a laptop, in a SQLite file, kept in step with a libSQL database: at
Turso, at Bunny Database, or on a server of your own. `schema.sql` is its
tables and `shop.sql` its rows.

## Sync it

smugglr moves rows and never creates a table, so the database needs the tables
of `schema.sql` first. Your service's own shell or dashboard runs it.

```sh
sqlite3 shop.db < schema.sql
sqlite3 shop.db < shop.sql
export LIBSQL_AUTH_TOKEN=...
smugglr sync shop.db libsql://shop-ada.turso.io
```

The token is read from the variable at each run, and smugglr neither prints it
nor saves it. A server of your own without TLS is
`libsql://127.0.0.1:8080?tls=0`; it is sent a token only when the variable is
set.

To sync two services with each other, name each one's variable in smugglr's
`config.toml`:

```toml
[places."libsql://shop-ada.turso.io"]
auth_token_var = "TURSO_TOKEN"

[places."libsql://shop-ada.lite.bunnydb.net"]
auth_token_var = "BUNNY_TOKEN"
```

## Test it

`pnpm test` is one story of the shop, told in `test/run.mjs`, with the binary
built from this repository, which needs Rust's `cargo`:

```sh
pnpm vendor
pnpm install
pnpm test
```

`pnpm vendor` downloads the libSQL server the story runs against, sqld 0.24.31
for Linux or macOS, and checks its sha256.

To tell the same story to a service, give it an empty database there. The story
creates the shop's tables in it, and leaves them:

```sh
LIBSQL_URL=libsql://shop-ada.turso.io LIBSQL_AUTH_TOKEN=... pnpm test
```
