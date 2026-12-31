# smugglr

smugglr keeps SQLite databases in step. One Rust binary, five kinds of place: a local file, a service that speaks HTTP-SQL, Cloudflare D1, a libSQL database at Turso, at Bunny or on a server of your own, and rqlite. On a local network where nobody is in charge, `smugglr mesh` keeps the nodes in step as changes happen. Each row is compared by a 16-byte BLAKE3 hash of its contents, so only rows that changed cross the wire. A row changed in both places stops and is named; nothing is overwritten unless you say so.

smugglr is not a database. It moves rows between databases and keeps its own memory in files in its config directory.

## Install

The GitHub release for tag v0.6.7 (https://github.com/rafters-studio/smugglr/releases) carries one archive per target: `smugglr-<target>.tar.gz` for `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, `x86_64-apple-darwin` and `aarch64-apple-darwin`, and `smugglr-x86_64-pc-windows-msvc.zip` for Windows. smugglr publishes no checksum file.

With `install.sh`, on Linux and macOS, x86_64 or aarch64:

```
curl -fsSL https://raw.githubusercontent.com/rafters-studio/smugglr/main/install.sh | bash
```

It installs the latest release's binary to `~/.local/bin/smugglr`, and says how to add that directory to `PATH` when it is not on it. `SMUGGLR_VERSION=v0.6.7 bash install.sh` installs that tag.

With `install.ps1`, on Windows x86_64, in Windows PowerShell 5.1 and PowerShell 7:

```
irm https://raw.githubusercontent.com/rafters-studio/smugglr/main/install.ps1 | iex
```

It downloads the latest release's `smugglr-x86_64-pc-windows-msvc.zip` and installs `smugglr.exe` to `$HOME\.local\bin\smugglr.exe`. It runs the new binary with `--version` from that folder first, so a failure leaves an earlier install as it was. When the folder is not on `PATH` it prints the one command that adds it and changes nothing. `$env:SMUGGLR_VERSION` installs a tag, with or without the `v`:

```
$env:SMUGGLR_VERSION = 'v0.6.7'; irm https://raw.githubusercontent.com/rafters-studio/smugglr/main/install.ps1 | iex
```

Any other architecture is refused by name, and nothing is installed. The installer's output is not shown here: the README's blocks are pasted from runs of the binary, and `install.ps1` runs only on Windows.

From source:

```
cargo install --git https://github.com/rafters-studio/smugglr --tag v0.6.7 smugglr
```

## First sync

The first place named is the source, the second the target. `--dryrun` writes nothing.

```
$ smugglr sync laptop/shop.db server/shop.db --dryrun
smugglr sync: preview
  first sync: a row on one side only is copied as new; deletes are not seen
  weight: 3 rows, 68 B in 1 table
  products: would move, 3 to target, 0 to source, 0 deleted in target, 0 deleted in source, 0 overwritten in target, 0 overwritten in source
```

```
$ smugglr sync laptop/shop.db server/shop.db
smugglr sync: done
  first sync: a row on one side only is copied as new; deletes are not seen
  weight: 3 rows, 68 B in 1 table
  products: moved, 3 to target, 0 to source, 0 deleted in target, 0 deleted in source, 0 overwritten in target, 0 overwritten in source
$ echo $?
0
```

Same counts. Run it again and the record says `in step`:

```
$ smugglr sync laptop/shop.db server/shop.db
smugglr sync: done
  products: in step
```

After a row is edited on each side and another deleted, `--json` prints the record as one JSON object:

```
$ smugglr sync laptop/shop.db server/shop.db --json
{
  "status": "done",
  "first_sync": false,
  "deletes_seen": true,
  "tables": {
    "products": {
      "status": "moved",
      "to_target": 1,
      "to_source": 1,
      "deleted_in_target": [
        "sku-0233"
      ],
      "deleted_in_source": [],
      "overwritten_in_target": [],
      "overwritten_in_source": []
    }
  },
  "ignored": []
}
```

## A row changed in both places

smugglr stops rather than choose, names the row, and exits 3. A stop in one table does not hold the others back: when another table moved first, the run is `stopped in part` and exits 4.

```
$ smugglr sync laptop/shop.db server/shop.db
smugglr sync: stopped
  products: stopped
    rows: sku-0412
    These rows changed in both places since the last sync. smugglr stops rather than choose. Rerun with --sync-mode source or target to keep one place's copy, or name a steering column and use --sync-mode last.
$ echo $?
3
```

`--sync-mode source` keeps the source's copy, `target` the target's, `last` the copy whose steering column (named in the config) is further on. The preview names each row it would overwrite; the run overwrites exactly those.

```
$ smugglr sync laptop/shop.db server/shop.db --sync-mode source --dryrun
smugglr sync: preview
  products: would move, 1 to target, 0 to source, 0 deleted in target, 0 deleted in source, 1 overwritten in target, 0 overwritten in source
    overwritten in target: sku-0412
```

```
$ smugglr sync laptop/shop.db server/shop.db --sync-mode source
smugglr sync: done
  products: moved, 1 to target, 0 to source, 0 deleted in target, 0 deleted in source, 1 overwritten in target, 0 overwritten in source
    overwritten in target: sku-0412
```

## Places

| address | place | credentials |
| --- | --- | --- |
| `./shop.db` | a local SQLite file | none |
| `https://...` | a service that speaks HTTP-SQL | none sent |
| `d1://<database-name>` | a Cloudflare D1 database | `CLOUDFLARE_ACCOUNT_ID`, `CLOUDFLARE_API_TOKEN` |
| `libsql://<host>` | a libSQL database: Turso, Bunny Database or a server of your own | `LIBSQL_AUTH_TOKEN` |
| `libsql://<host>:<port>?tls=0` | a libSQL server without TLS | `LIBSQL_AUTH_TOKEN`, when it is set |
| `rqlite://<host>:<port>` | an rqlite database, by one of its nodes, the same one every time | `RQLITE_AUTH`, as `name:password`, when it is set |
| `rqlite://<host>:<port>?tls=0` | an rqlite node without TLS | the same |

The D1 token needs D1 edit permission. A missing variable is refused by name, exit 2.

A libSQL or rqlite address takes nothing else. One with more in it, such as `?authToken=` or a name and password before the host, is refused without being printed. To sync two such services with each other, name the variable that holds each one's token, or name and password, in the config:

```toml
[places."libsql://shop-ada.turso.io"]
auth_var = "TURSO_TOKEN"

[places."libsql://shop-ada.lite.bunnydb.net"]
auth_var = "BUNNY_TOKEN"
```

smugglr remembers a database by its address. Another node of the same rqlite cluster is another address, so the next run there is a first sync, which sees no deletes and brings deleted rows back. A server with TLS needs a certificate from a public authority; one signed by your own is refused.

`examples/libsql` is a shop kept in step with a libSQL database, and `examples/rqlite` the same shop with rqlite.

smugglr keeps no secrets and has no environment of its own: it runs inside the environment of the project that calls it. Each project's `.env` holds the variables, or a secrets manager does. With 1Password Environments:

```
op run --environment=<id> -- smugglr sync ./shop.db d1://shop
```

Before it reads a row, smugglr checks that both places hold the same tables with the same columns. A difference stops the run and writes nothing. Tables a sync should not touch in a shared database go in the config's `ignore` list, and the check skips them. `sqlite_*` and D1's `_cf_*` tables are ignored without being listed. `--table` limits which tables move, not which are checked.

A service gives only so much in one answer: 50 MB from D1, 10 MB from a libSQL server. A table that fits is read in one request; one that does not is read in pages by its primary key, so no table is too big to sync for its size. `max_answer` in the config sets another limit. Two things stop such a run, with exit 3 when nothing was written yet, naming the table: a row that does not fit one answer by itself, and rows added or deleted in the table during each of three reads of it. Run again after the second, at a quieter time if it goes on. A table where two rows share a key that holds `NULL` may stop the same way. A row too large for the service it is going to stops the run when its table is written, with exit 4: the tables before it are done, and later runs stop at the same row until it is smaller or `max_answer` is higher.

A sync writes rows parents before children, then deletes them children before parents. A parent's deletes wait while a table that references it is not synced in full by the run: left out by `--table`, stopped, or holding a row refused or read back different. Its rows may not have moved yet, and a cascade in the other place would take them. The record names the held rows and the tables they wait for, the run is not done, and the first run that syncs those tables makes the deletes. A row the run would write into a place that enforces foreign keys, referencing a row that place does not hold and the run does not write there, stops by name instead of being refused: most often its parent was deleted there while the other place pointed the row at it. Put the parent back where it was deleted, or delete the row or point it at a row both places hold, and the next run is done. One change needs the other order: a row in a table that foreign keys reference is deleted and its `UNIQUE` value given to another row, new or old, both since the last sync. The other place still holds the deleted row, refuses the value with `UNIQUE constraint failed`, exit 4, and so does every run after it. In the place that changed, give the row that now holds the value a temporary one and sync; then set the value back and sync again. Syncing between the delete and the reuse avoids it.

`smugglr sync <local> <place> --migratr [dir]` carries a migratr migration from a local database to a place: it runs the migration locally and stops for a check, then a second run carries it and syncs. After each migration, the first run compares every table that migration does not name with what it held before, the tables you `ignore` included. If a row changed, the run names the table, and never what a row of an ignored one holds, and exits 4 with nothing carried, and `.migratr/snapshots/<database>.smugglr-before.db` holds the rows as they were. The message says how to put it back, which also undoes what else changed in the local database since. Until then, `--migratr`, a plain `smugglr sync` of that database and a `smugglr stash` from it stop with exit 3, since each would carry the missing rows as deletes. The snapshot has that name from before the migration runs until the check has passed, so a run that is killed in between is held back too. The next `--migratr` run goes on by itself when no migration had run. When one had, it runs it again on a copy of the snapshot, and goes on when that changes no such row and gives the rows the database holds now; an edit made since stops it. If the migration was meant to do it, such as a `drop_table` whose `ON DELETE CASCADE` empties a child, set `safe = false` under `[migratr]`. A migration with raw SQL names no table, so the run says that it was not checked and goes on. `smugglr sync --help` describes it, and `docs/integer-keys.md` says what happens to a table keyed `INTEGER PRIMARY KEY` written in two places.

## Config

`$XDG_CONFIG_HOME/smugglr/config.toml`, else `$HOME/.config/smugglr/config.toml`:

```toml
steering = "updated_at"
ignore = ["audit", "cache_*"]
max_wire = "250 MB"
graveyard = 43200

[tables.orders]
steering = "modified"
```

`max_wire` caps a first sync, 100 MB when unset. A first sync heavier than the cap stops with exit 5 and names the commands that move it. Here `max_wire = "10 B"` trips on two small rows:

```
$ smugglr sync ./laptop/shop.db ./server/shop.db | sed "s#$PWD#.#g"
smugglr sync: too much
  first sync: a row on one side only is copied as new; deletes are not seen
  Too much for one sync: 2 rows, 44 B in 1 table.
  Move it with: smugglr stash ./laptop/shop.db <dir> --key-file <path> --node <name> --whole, then smugglr retrieve ./server/shop.db <dir> --key-file <path> --node <name>
```

A value over 2 MB is not carried: the record names its row as refused, and every other row moves. `max_value`, written as `max_wire` is, raises that, up to the smaller limit of the two places: 475 MB for a local file or rqlite, 2.375 MB for libSQL and 950 kB for D1, where a larger value is refused whatever `max_value` says. Here `n2` holds 3 MB, and with `max_value = "4 MB"` the next run carries it:

```
$ smugglr sync ./laptop/shop.db ./server/shop.db | sed "s#$PWD#.#g"
smugglr sync: done
  first sync: a row on one side only is copied as new; deletes are not seen
  weight: 2 rows, 3.0 MB in 1 table
  notes: moved, 1 to target, 0 to source, 0 deleted in target, 0 deleted in source, 0 overwritten in target, 0 overwritten in source
  refused: notes n2: a value of 3000000 bytes in body is over the value limit of 2000000 bytes for ./server/shop.db
```

`max_answer` sets the most one answer of a service may carry when smugglr reads rows from it, written as `max_wire` is: for every service at the top of the file, for one under its address as the command line names it. Without it, D1's is 50 MB and libSQL's 10 MB, and rqlite or a service at an `https://` address is asked for a whole table until it refuses one. With it, the service adds up a read's bytes before it answers, so it reads those rows twice, and one that bills by rows read bills for both. A size that cannot be read is a usage error, exit 2.

```toml
max_answer = "20 MB"

[places."d1://shop"]
max_answer = "5 MB"
```

### Dates in the steering column

smugglr reads both copies of a row's steering value as moments in time, so `2026-12-26 15:00:00` is later than `2026-12-26T08:00:00.000Z`. It never changes a date in a database: a row that moves carries the text it had. With nothing set it reads:

| stored | read as |
| --- | --- |
| `2026-12-26`, `2026-12-26 15:00`, `2026-12-26 15:00:00`, `2026-12-26T15:00:00.000Z`, `2026-12-26T07:00:00-08:00` | the date and time; UTC when it has no zone, midnight when it has no time |
| a number up to 253402300799 | seconds since 1970 |
| a larger number | milliseconds since 1970 |
| a UUIDv7, as text with or without hyphens or as a 16-byte blob | the time in it |

A version number is read the same way, and orders as the number it is: 10 is further on than 9. A number with a fraction below 5373484.5, such as a Julian day, is not a date; it orders against other numbers only, and 2jz-gte reads its table whole.

Any other text needs `format`, in strftime notation, beside the `steering` it belongs to. Day first, for every table, and month first, for one:

```toml
steering = "updated_at"
format = "%d/%m/%Y"

[tables.orders]
steering = "modified"
format = "%m/%d/%Y %I:%M %p"
```

The first reads `31/12/2026`, the second `12/31/2026 03:00 PM`. A table that names its own `steering` and no `format` has none; one that gives only `format` uses it on the column named for every table. With a `format`, text is read that way and no other. Digits stored as text are text: `format = "%s"` reads seconds. A format that is not strftime notation, cannot give a whole date, or uses `%Z` is a usage error, exit 2:

```
$ smugglr sync laptop/shop.db server/shop.db
./cfg/smugglr/config.toml: format is "%H:%M", which cannot give a whole date; one that can is "%d/%m/%Y %H:%M"
```

smugglr does not guess. A value that cannot be read has no order, as if the row had no steering value, so two copies that differ follow `--sync-mode`, and under `stop` or `last` the row stops. Here `n1` is stamped `03/04/2026` on the laptop and `20/03/2026` on the server, on the 2jz-gte engine, with no format:

```
$ smugglr sync laptop/shop.db server/shop.db
smugglr sync: stopped
  read whole: notes (a value in modified is not a date smugglr can read; say how modified writes one with a line beside steering in the config, such as format = "%d/%m/%Y" for 31/12/2026)
  notes: stopped
    rows: n1
    These rows changed in both places since the last sync. smugglr stops rather than choose. Rerun with --sync-mode source or target to keep one place's copy, or name a steering column and use --sync-mode last.
To see what the places are and what a sync meets: smugglr sync laptop/shop.db server/shop.db --discover
```

With `format = "%d/%m/%Y"` the laptop's copy is April 3 and is kept:

```
$ smugglr sync laptop/shop.db server/shop.db
smugglr sync: done
  notes: moved, 1 to target, 0 to source, 0 deleted in target, 0 deleted in source, 0 overwritten in target, 0 overwritten in source
$ sqlite3 server/shop.db "select * from notes"
n1|laptop edit|03/04/2026
```

Then a row stamped `2026-04-05`, which does not fit the format, is added on the laptop. It moves, and the record names the column:

```
$ smugglr sync laptop/shop.db server/shop.db
smugglr sync: done
  read whole: notes (a value in modified does not fit format = "%d/%m/%Y"; change that line in the config to say how modified writes a date, such as format = "%d/%m/%Y" for 31/12/2026)
  notes: moved, 1 to target, 0 to source, 0 deleted in target, 0 deleted in source, 0 overwritten in target, 0 overwritten in source
```

### Engine

`engine` chooses what `smugglr sync` compares with, and what [`smugglr mesh`](#engine-in-a-mesh) reads: `s50`, the default, or `2jz-gte`. s50 reads every row of both places on every run and keeps a hash for each. 2jz-gte keeps one cursor per table, `last_sync` in this config file: the furthest steering value either place held. With it, a run asks each place only for the rows from the day before it, and works from those at or past it. Steering may name several columns, comma-separated. 2jz-gte runs only when the config names it:

```toml
engine = "2jz-gte"
steering = "updated_at"
```

smugglr writes `last_sync` after a run that is done, under a heading for the two places, and leaves the rest of the file as you wrote it. Here `laptop/shop.db` holds `n1`, `n2` and `n3`, stamped a day apart:

```
$ smugglr sync laptop/shop.db server/shop.db
smugglr sync: done
  notes: moved, 3 to target, 0 to source, 0 deleted in target, 0 deleted in source, 0 overwritten in target, 0 overwritten in source
$ sed "s#$PWD#.#g" cfg/smugglr/config.toml
engine = "2jz-gte"
steering = "updated_at"

[last_sync."./laptop/shop.db <> ./server/shop.db"]
notes = "2026-12-22T09:00:00.000Z"
```

The heading holds each place's address, a file's as its full path, and is the same whichever place is named first. Do not put credentials in a place's address: the address is written to the config.

`last_sync` is a date and time in UTC, to the millisecond, whatever form the steering column holds. Set it back, and the next run reads the rows from there on again. That finds a row stamped behind it, which otherwise only a read of the whole table finds. Remove the line, and the next run reads every row.

A table is read whole, every row in both places, when:

- it has no `last_sync` yet, or no steering column;
- its `last_sync` is not a date smugglr reads with nothing set, or is later than now. Text goes in quotes. smugglr writes none like that, so a row stamped in the future hides no other row;
- its steering column has a `format`: how such text sorts does not say when it is, so the table is read whole on every sync;
- its steering column is a UUIDv7 in the primary key. That time is when the row was made and does not change when the row is edited, so an edit would never be past `last_sync`. The table keeps none;
- a row in either place has no value in any steering column, or one that cannot be read. Such a row is never at or past a `last_sync`, so it would be missed. The table keeps no `last_sync` while it holds one, and the record names it.

One such value is not found this way: text written like a date from 2000 on that cannot be one, such as `2026-02-30`. Added or edited once the table has a `last_sync`, and sorting before the day before it, that row is not returned, like any row stamped behind `last_sync`. It is not carried and the record does not name it until the table is next read whole. Before 2000, as with `0000-00-00`, it is found.

Rows stamped before 2000, or in a style that does not sort by time, a UUIDv7 among them, are asked for on every run and those before `last_sync` passed over, so a column of them costs more than one of ISO dates.

Index the steering column in both places. smugglr never adds an index, or anything else, to a database, so this one is yours to add:

```sql
CREATE INDEX orders_updated_at ON orders (updated_at);
```

With it, a place finds the rows from the day before `last_sync` without reading the rest. It is the day before because a date written in another time zone can carry an earlier day. So a day that holds many rows, as after a bulk import, is read again on each sync until `last_sync` is two dates past it. On 3,500,000 rows a sync of 20 changes took 40 ms with the index and 664 ms without. Without one the answer is the same, but every sync reads the whole table to find it, and a service that bills by rows read bills for all of them. When steering names several columns, each needs its own index. An index does nothing for a table that is read whole, or for `s50`, which reads every row.

2jz-gte carries no deletes. When rows are deleted with `DELETE`, use `s50`. On 2jz-gte a row removed with `DELETE` stays in the other place. Behind `last_sync` it is not read, and the places stay different; at or past it, it is a row one place alone holds, and it is copied back. When a table is read whole, every such row is copied back. Here `n1` and `n3` are deleted on the laptop after the first sync:

```
$ smugglr sync laptop/shop.db server/shop.db
smugglr sync: done
  notes: moved, 0 to target, 1 to source, 0 deleted in target, 0 deleted in source, 0 overwritten in target, 0 overwritten in source
$ sqlite3 laptop/shop.db "select id from notes"
n2
n3
$ sqlite3 server/shop.db "select id from notes"
n1
n2
n3
```

`n3` was at `last_sync` and came back; `n1` was behind it and stays gone from the laptop and present on the server. Then `n4` is added on the laptop with no `updated_at`, the table is read whole, and `n1` comes back too:

```
$ smugglr sync laptop/shop.db server/shop.db
smugglr sync: done
  read whole: notes (a row has no steering value)
  notes: moved, 1 to target, 1 to source, 0 deleted in target, 0 deleted in source, 0 overwritten in target, 0 overwritten in source
$ sqlite3 laptop/shop.db "select id from notes"
n1
n2
n3
n4
```

A row marked deleted in a column of its own, named in `steering`, travels as an edit.

An adapter written outside smugglr without `Place::select` cannot be synced on 2jz-gte (#703), and the browser does not use it.

An engine smugglr does not know is a usage error, exit 2, before a place is opened:

```
$ smugglr sync laptop/shop.db server/shop.db 2>&1 | sed "s#$PWD#.#g"
./cfg/smugglr/config.toml: engine is "fast"; the engines are 2jz-gte and s50
```

The exit code of that run, taken from the binary and not the pipe, was 2.

## In a web app

A web app can use smugglr through the npm package [`smugglr`](packages/web/README.md): a browser tab gets a SQLite database of its own, and syncs it with an endpoint the app names. [`@smugglr/zustand`](packages/zustand/README.md) and [`@smugglr/nanostores`](packages/nanostores/README.md) make a store a view on a table of the tab's database.

## A large first sync

`smugglr stash` writes rows into a signed blob in a directory; `smugglr retrieve` applies the blob at the other place. Both sides share one key file of 64 hex digits (`openssl rand -hex 32 > shop.key`) and name themselves with `--node`.

```
$ smugglr stash a/shop.db blobs --key-file shop.key --node laptop --whole
blobs/1793029348893-b3e7393d49f72c5cb0802f80bfc414ca.blob
```

```
$ smugglr retrieve b/shop.db blobs --key-file shop.key --node phone
smugglr sync: done
  products: moved, 3 to target, 0 to source, 0 deleted in target, 0 deleted in source, 0 overwritten in target, 0 overwritten in source
  targets remaining: 
$ echo $?
0
```

A retrieve drops changes the same way, and names each with its change hash. `smugglr retrieve <place> --key-file <path> --node <name> --replay <change hash>` takes no blob; it decides the dropped change again and exits. A change dropped here is a row re-created inside the graveyard window:

```
$ smugglr retrieve b/shop.db blobs/1793029352129-f96dca92cc240975f6584d8930ab08a1.blob --key-file shop.key --node phone
smugglr sync: done
  dropped: notes n1, its key is in the graveyard, change f83318454e7df3a77410b8f707dd567c327e59763e5390426f002830016c348e
  targets remaining: 
```

```
$ smugglr retrieve b/shop.db --key-file shop.key --node phone --replay f83318454e7df3a77410b8f707dd567c327e59763e5390426f002830016c348e
smugglr sync: done
  notes: moved, 1 to target, 0 to source, 0 deleted in target, 0 deleted in source, 0 overwritten in target, 0 overwritten in source
$ echo $?
0
```

A sync between those two places afterwards still counts as a first sync, so it does not see deletes. The rows already match, so none move.

Every change smugglr carries between devices has a sunset, the graveyard setting (12 hours by default), and past it the change is dead. Clocks should agree to within one twelfth of the sunset.

## Exit codes

| code | meaning |
| --- | --- |
| 0 | Done, or a preview. |
| 2 | Usage error: a bad flag or place, a missing variable of a service's, a config smugglr cannot read. |
| 3 | Stopped before writing anything. |
| 4 | Wrote something and is not done. Run it again. |
| 5 | Too much for the wire. Nothing was sent. |

## Mesh

`smugglr mesh <place> --key-file <path>` keeps one database in step with every other node on the local network that holds the same key. There is no server, no hub and no coordinator, and any node can leave while the rest go on. Each change goes out as it happens and is resent to each peer until that peer has decided it. `smugglr sync <place> --sync-type mesh --key-file <path>` is the same command. The protocol is in `docs/mesh-protocol.md`.

A mesh is one shared key. `keygen` writes it with `chmod 600`; copy the file to every node.

```
$ smugglr mesh keygen --key-file ./mesh.key
smugglr mesh: wrote key 2373c72a9e5e965a to ./mesh.key
```

The key file holds one base64 key per line, newest last; a line starting with `#` is a note. A node signs and seals with the newest key and also accepts the one before it; a datagram sealed with an older key does not open. A key is rotated by appending a new one. On unix a node refuses a key file its group or others can read, and exits 2:

```
$ chmod 644 ./loose.key
$ smugglr mesh ./laptop/node.db --key-file ./loose.key
./loose.key: the key file is readable by its group or others; chmod 600 ./loose.key fixes it
$ echo $?
2
```

Every datagram is sealed with XChaCha20-Poly1305 under a key derived from the shared key, and each envelope is signed under another, so a capture of the traffic holds no row value and no key. No key is ever printed; a key is named by its `key_id`.

A node announces itself by broadcast and learns each peer's address from where its datagrams come from. After that it talks to peers by unicast. On a network that carries no broadcast (WireGuard, Tailscale, a cloud network) the `peers` setting names the addresses to announce to. A node is named by its machine's name, `hostname` or `COMPUTERNAME` on Windows, so every node needs its own name. The two nodes below share one machine, each with its own port and a one-line `hostname` script ahead of the real one on its `PATH`, and name each other in `peers`:

```toml
# laptop's config.toml
port = 31401
peers = ["127.0.0.1:31402"]
```

```toml
# desktop's config.toml
port = 31402
peers = ["127.0.0.1:31401"]
graveyard = 3
```

`graveyard = 3` on desktop is for the sunset demonstration below; leave it out for a real mesh.

Both tables exist before the nodes start. A node's first run notes the rows already in its database and sends none of them; use stash and retrieve to bring a new node up to date.

```
$ smugglr mesh ./node.db --key-file ../mesh.key   # on laptop
smugglr mesh: node laptop on UDP port 31401, key 2373c72a9e5e965a
$ smugglr mesh ./node.db --key-file ../mesh.key   # on desktop
smugglr mesh: node desktop on UDP port 31402, key 2373c72a9e5e965a
```

A row written on laptop reaches desktop with no sync run, whichever program wrote it. A delete crosses the same way.

```
$ sqlite3 ./node.db "insert into notes values('n1','first note');"   # on laptop
$ sqlite3 ./node.db "select * from notes"   # on desktop
n1|first note
# desktop, output so far
smugglr mesh: node desktop on UDP port 31402, key 2373c72a9e5e965a
smugglr mesh: applied 1 change to notes from laptop, key 2373c72a9e5e965a
```

```
$ sqlite3 ./node.db "delete from notes where id='n1'"   # on laptop
$ sqlite3 ./node.db "select count(*) from notes"   # on desktop
0
# desktop, output so far
smugglr mesh: node desktop on UDP port 31402, key 2373c72a9e5e965a
smugglr mesh: applied 1 change to notes from laptop, key 2373c72a9e5e965a
smugglr mesh: applied 1 change to notes from laptop, key 2373c72a9e5e965a
```

A node that starts after being away longer than the sunset (the `graveyard` setting, 12 hours by default; 3 seconds here) says so, and names the commands that catch it up. It keeps running for new changes.

```
$ smugglr mesh ./node.db --key-file ../mesh.key   # on desktop, restarted after being stopped longer than its graveyard (3 seconds); the scratch directory is shown as .
smugglr mesh: node desktop on UDP port 31402, key 2373c72a9e5e965a
smugglr mesh: this node has been away 4 seconds, longer than the sunset (3 seconds); changes made meanwhile may not reach it. Catch up with: smugglr stash <a peer's place> <dir> --key-file <path> --node <name> --whole, then smugglr retrieve ./node.db <dir> --key-file <path> --node desktop
```

A change too large for one datagram is refused loudly and dropped from the outbox, so it does not hold up the changes after it. On macOS the limit is about 9 KB (`net.inet.udp.maxdgram`). Move the row with stash and retrieve.

```
$ sqlite3 ./node.db "insert into notes values('big', <30,000 characters>);"   # on laptop
# laptop, output so far
smugglr mesh: node laptop on UDP port 31401, key 2373c72a9e5e965a
smugglr mesh: a change to notes ["'big'"] is too large for one datagram and is not sent; catch it up with smugglr stash and smugglr retrieve
```

### Dropped changes and replay

A node decides each change it hears. An insert for a key deleted inside the graveyard window is dropped: the record names it with its change hash, and the node keeps the change and its values in a dropped log. Here laptop deletes `n1`, then writes it again, and desktop drops the second insert:

```
$ sqlite3 ./node.db "insert into notes values('n1','back again');"   # on laptop, after the delete above
$ sqlite3 ./node.db "select count(*) from notes"   # on desktop
0
# desktop, output so far
smugglr mesh: node desktop on UDP port 31402, key 2373c72a9e5e965a
smugglr mesh: applied 1 change to notes from laptop, key 2373c72a9e5e965a
smugglr mesh: applied 1 change to notes from laptop, key 2373c72a9e5e965a
smugglr mesh: dropped a change to notes ["'n1'"] from laptop: its key is in the graveyard (change d41d2b98df9b09d1949d51b387a584fad11c4ef1d550ad0d5aa878393615d3a5)
```

`--replay <change hash>` decides that logged change again on this node, with a fresh sunset, overriding the drop. It prints what came of it and exits; what it wrote reaches the other nodes when the node next runs. An unknown hash is a usage error, exit 2.

```
$ smugglr mesh ./node.db --key-file ../mesh.key --replay d41d2b98df9b09d1949d51b387a584fad11c4ef1d550ad0d5aa878393615d3a5   # on desktop
smugglr mesh: applied 1 change to notes from laptop, key 2373c72a9e5e965a
smugglr mesh: replayed change d41d2b98df9b09d1949d51b387a584fad11c4ef1d550ad0d5aa878393615d3a5
$ echo $?
0
$ sqlite3 ./node.db "select * from notes"   # on desktop
n1|back again
```

| setting | default | what it does |
| --- | --- | --- |
| `port` | 31415 | the UDP port a node broadcasts and listens on |
| `peers` | none | addresses to announce to, `host` or `host:port` |
| `backpressure` | 6 MB | the most the outbox of unacknowledged changes holds; at the line the node takes no new changes in until acknowledgements bring it down |
| `graveyard` | 12 hours | seconds a change is carried; sets each change's sunset |
| `engine` | `s50` | `2jz-gte` reads only the rows that may be new, and every row again after ten minutes |

### Engine in a mesh

A node finds its own changes by reading its database when something was written to it. On `s50`, the default, it reads every row. With `engine = "2jz-gte"` and a `steering` column in the config, a node reads every row when it starts, and after that asks each table only for the rows at or past the furthest steering value it has read, less ten minutes. The ten minutes are for a peer whose clock runs ahead and for a program that commits a row some time after it stamped it. A value later than now does not move where it reads from. Use it on a large database that is written to often, and index the steering column.

A row removed with `DELETE` is found at once: the node counts the rows, and reads the table whole when there are more or fewer than it knows of. When something was written, it also reads every row again once ten minutes have passed since it last did. These are found then and not at once:

- a row changed without its steering value moving;
- a row removed at the same time as one is added with such an old date, or one too large to send;
- a row edited with a date more than ten minutes before the furthest value read, such as one an import, a restore or a trigger writes with an old date, or `smugglr sync` brings from another place. A date without a zone is read as UTC, so programs that write local time are hours behind those that write UTC.

`--sync-mode last` in a mesh takes one steering column.

A table that a [direct sync](#engine) on 2jz-gte reads whole is read whole here too, each time something was written to the database, and the node names it once:

```
smugglr mesh: reads notes whole: a row has no steering value
```

Designed and tested for up to 50 nodes. Clocks should agree to within one twelfth of the sunset.

### Not in 0.6.7

- Retiring the previous key. A node accepts the key before the newest with no end date; nothing removes it but taking it out of the key file.

The outputs above were pasted from 0.6.1. Since then a large row crosses the mesh in parts (#600), a node away past the sunset takes a stash from a peer over the mesh (#630), `smugglr mesh remove` and the name check are built (#628), and `smugglr mesh --help` describes them. This section is being rewritten for them.

## Sync types not built yet

`--sync-type` accepts `direct` and `mesh`. `hub` and `multi` are refused as not built yet.

```
$ smugglr sync laptop/shop.db server/shop.db --sync-type hub 2>&1 | head -1
--sync-type hub is not built yet
```

Every output block above was pasted from a run of the binary against local SQLite files; the mesh blocks come from two nodes on one machine.
