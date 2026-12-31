# Changelog

All notable changes to smugglr are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.7.0] - 2026-12-31

libSQL, at Turso, at Bunny or on a server of your own, and rqlite are places
now. A D1 table over 50 MB syncs. An idle `smugglr mesh` node on a local file
costs next to nothing, and the mesh can run on the 2jz-gte engine.

0.6.7 and earlier can lose rows in ways this release mends, so upgrade:

- A sync could delete a row it had just refused to carry, in the only place
  that had it (#755). It took a new row with a value over `max_value` (2 MB
  when unset) or a place's own limit, which references another row by a foreign
  key with `ON DELETE CASCADE`, and that other row deleted in the other place.
  The run carried the delete, the cascade took the refused row, and the run
  said "done" and exited 0.
- `smugglr sync --migratr` could empty tables below the one it rebuilt (#783).
- `smugglr retrieve` of a whole blob could undo newer changes and delete rows
  that nobody had deleted (#788), and a blob taken again could bring back a row
  deleted here (#796).
- A mesh node started again forgot a machine that was asleep (#772), and could
  bring back a row deleted just before (#790).
- A hosted place could keep the older of two changes to one row (#778).

Known issues:

- A device that has retrieved nothing for longer than the sunset, 12 hours when
  unset, can still lose rows to a whole blob whose maker never had them (#788).
  They are named, and the run says done. It can happen after one night: a note
  stashed in the evening is past its sunset the next noon, so the other device
  drops it, and its whole blob lacks it. If you pass blobs between devices, set
  `graveyard` to more than you are ever away, such as 1209600 for 14 days, on
  every device, and keep the blobs that long (#801). A browser tab takes it as
  `graveyard` in what is passed to `stash` and `retrieve`. Do it while the
  devices are in step. A row made again under a key deleted in that time is
  dropped, and named, until the 14 days are up. For a mesh of three or more,
  see #773 first.
- Two cases can still end "done" with the wrong copy of a row (#788). A new
  device takes the whole blob of a device that had been away, and then an older
  one from another device: an edit can go back to the one before it. And where
  devices began as copies of one database, an edit made before a device's first
  stash gives way to a delete in another's whole blob.
- A mesh node that gives a stash before it has looked at its own latest changes
  can leave one of them different on the node that takes it (#780). A database
  file over `stash_max`, 64 MB when unset, is never sent as a stash. On a very
  busy machine, our tests with a 30-second sunset also left rows different that
  no node named, and the cause is not known.
- In a mesh, what is owed to a machine that is asleep, or gone and not removed,
  can fill a node's outbox. The node then sends new changes to nobody until the
  sunset (#773). `smugglr mesh remove` takes a machine off for good.
- A mesh change that passes its sunset, 12 hours when unset, before a machine
  has acknowledged it is let go, and the node that made it does not say so
  (#779). Nor does a row reach a machine that its writer had not yet met when
  the others took it: bring that machine up to date with stash and retrieve.
- A device that already held the same rows before its first `retrieve` does not
  send a delete it makes before its next stash (#795).
- With `--sync-mode last`, a row edited more than once on another device, with
  yours between its edits, stops in `retrieve` (#787).
- A row added in the other place during a sync, beneath a row the sync deletes
  there, goes with an `ON DELETE CASCADE` and is not named (#792).

### Fixed

- `smugglr sync --migratr` uses migratr 0.3.1 (#783). In 0.6.4 to 0.6.7 a
  migration that rebuilt a table could delete rows, or empty their references,
  in the tables two or more levels below it, and the run said "done". That is
  so for a foreign key with `ON DELETE CASCADE`, `SET NULL`, or `SET DEFAULT`
  with no default. One level was enough where the foreign key names its table
  in single quotes. Updating does not bring lost rows back; migratr's
  changelog for 0.3.1 says how to tell whether a migration did it.
- A row refused for its value is no longer taken by a cascade (#755). In the
  place that has the row, the deletes of the tables it references, directly or
  through others, are held and named, and the run is not done, as when a table
  is left out of a run. Delete the row, or raise `max_value` and point the row
  at a parent both places hold, and the next run makes them.
- Several changes to one row that reach a hosted place together are all
  written (#778). From 0.6.0 to 0.6.7 only the first of them was: a second was
  compared with the row as it was before the batch. It happened to a D1 or
  HTTP-SQL database and to a browser tab's own, never to a local file, in two
  ways. A retrieve of several blobs with two or more changes to one row could
  leave an older version there, exit 4, and say that something in the place
  changes rows; retrieving again did not help. And from 0.6.1 a `smugglr mesh`
  node on a service took a second change as written when it was not, and then
  offered the old row to its peers as its own edit, over the newer one.
  `smugglr sync` writes each row once, so it does not do this.
- `smugglr retrieve --sync-mode last` takes a later copy from a blob of changes too (#619).
  From 0.6.0 to 0.6.7 it never did from a blob of changes, only, since 0.6.2,
  from a whole one: it kept the older row here and said that the row waits for
  an earlier change, when none was missing. The row it replaces is now counted
  and named as overwritten. A row the other device edited more than once,
  with yours between its edits, still stops (#787): take a whole blob from the
  device with the later copy. When a row changes here while smugglr writes it,
  the record says that, and not that something is missing.
- A whole blob no longer undoes what is newer than it (#788). From 0.6.0 to
  0.6.7, `smugglr retrieve` of a whole blob (one stashed with `--whole`, or a
  device's first stash) put back every row not changed here since the last
  stash, and deleted every row it did not hold. Newer notes went, deleted ones
  came back, and the run said "done". Its rows are now decided as every other
  change is. One that was changed here, and differs from a copy smugglr cannot
  place, stops and is named, or follows `--sync-mode last`. A row the blob does
  not hold stays, unless the blob has its delete, or this device was away past
  the sunset: then it goes, and is named. A device's first stash never takes a
  row away for lacking it.

  Update every device. A copy from 0.6.7 or earlier that differs from the row
  here stops, and a row deleted there can stay here.
- An old copy of a row no longer undoes a delete or an edit made here that
  nobody has been sent yet (#790, #796). From 0.6.0 to 0.6.7, a blob taken
  again brought back a note deleted here and not yet stashed, in the version it
  held, and the next stash carried that note to the others. A `smugglr mesh`
  node from 0.6.1 to 0.6.7 did it with a late copy that came before it had
  looked at its rows; there an edit could go the same way under `--sync-mode
  last`. An insert of such a deleted row that is none of the last versions the
  device knows may be an old copy, or the row made again by another device: it
  stops and is named.
- A `smugglr mesh` node no longer reads its whole database when nothing has
  changed in it (#758). Since the first mesh release, 0.6.1, a node read and
  hashed every row again and again, waiting only twice as long as the last
  read took: on a large database about a third of a core, for as long as it
  ran. Two nodes on a database of 1.2 GB used 436 and 490 minutes of CPU in
  about 25 hours. A node on a local file now asks SQLite whether anything was
  committed since it last looked, and reads the tables only then. A node on a
  service, such as D1, still reads them again and again. When something did change,
  a look still reads every table.
- A first sync of a large D1 table is no longer refused as overloading D1
  (#763). The rows to copy were read with one statement for each; they are now
  read up to 100 to a statement, on every service. A read that D1 still
  refuses as overloaded is asked again after 10 seconds, three times, and then
  the run stops with D1's own words.
- The snapshot of `--migratr` is named by the database's whole file name,
  `laptop.db.smugglr.db` (#776). `laptop.db` and a `laptop.sqlite` beside it
  shared one name, so one could take the other's for its own. Finish a carry
  begun with an earlier release before you upgrade: its snapshot has the old
  name, so the second run stops for want of one.
- A `smugglr mesh` node that is started again still owes its changes to a
  machine that is asleep (#772). From 0.6.1 to 0.6.7 it forgot the peers it had
  heard, so in a mesh of three or more, what it wrote before the sleeping one
  woke never reached that one, and no node said so. Two machines were not
  affected. A node now keeps its peers, with their last addresses, in smugglr's
  own files, until `smugglr mesh remove` takes one off. The first start of the
  new version has no such record yet: start it with every machine awake. If a
  node was started again while a machine slept, compare the databases, or bring
  the one that slept up to date with stash and retrieve.
- A peer whose address the system refuses no longer keeps a `smugglr mesh` node
  from sending to the others (#772). The node took the refusal for a full send
  buffer, said so in its log, and sent nothing more that moment.

### Added

- The README says what happens to a value over 2 MB, and what `max_value` does
  (#755).
- A service's table that does not fit one answer is read in pages by its
  primary key, on either engine (#750). A D1 table over 50 MB used to stop the
  sync with D1's own error; it now syncs. A table that fits is read in one
  request, as before. The run stops, naming the table, when a row does not fit
  one answer by itself, or when the pages do not give as many rows as the table
  holds before and after, three times over.
- `max_answer` in the config sets the most one answer of a service may carry when rows are read,
  written as `max_wire` is, for every service or for one under
  `[places."<address>"]`, in place of the limit smugglr knows for it (#750).
- `libsql://<host>` is a place in every command that takes one: Turso, Bunny
  Database, or a libSQL server of your own, which is
  `libsql://<host>:<port>?tls=0` when it has no TLS (#751). The token comes from
  `LIBSQL_AUTH_TOKEN`, or from the variable `auth_var` names under
  `[places."<address>"]` in the config. `examples/libsql` keeps a shop in step
  with one.
- `rqlite://<host>:<port>` is a place in every command that takes one, with
  `?tls=0` for a node without TLS (#752). The name and password come from
  `RQLITE_AUTH`, as `name:password`, or from the variable `auth_var` names.
  `examples/rqlite` keeps a shop in step with one.

### Changed

- `engine = "2jz-gte"` in the config now holds in `smugglr mesh` too, which
  ignored it (#762). A node on it reads every row when it starts, and after
  that only the rows whose steering value is at or past the furthest it has
  read, less ten minutes, so a large database that is written to often no
  longer costs a read of every row after each write. When something was
  written it reads every row again once ten minutes have passed since it last
  did: a row changed without its steering value moving is found then and not
  at once. A row removed with `DELETE` is found at once, by counting rows. With no engine named, or `s50`, a
  node does as before.
- `smugglr exec` reads the config when it is given a service, so a config
  smugglr cannot read stops it, exit 2 (#751).
- `--discover` no longer calls a D1 table over 50 MB blocking, and its JSON no
  longer has `table_limit` (#750).
- For programs that use the crates: `Transport::table_limit` is now
  `answer_limit`, `Place::table_limit` is gone, `Place` gains `read_in_pages`,
  with a default (#750), `migratr::Request` and `Config` have a `services`
  (#750, #751), and the `var` of `smugglr_place::Error::Missing` is a `String`
  (#751).

## [0.6.7] - 2026-12-29

The browser package is `smugglr` on npm. Patch release: the command line, the
Rust crates, the memory format, the stash blob and the mesh wire are
unchanged since 0.6.6.

### Changed

- `smugglr` on npm is the browser package from this release on: `pnpm add
  smugglr`, then `import { open } from 'smugglr'` and `smugglr/engine` (#747).
  Until now npm's `smugglr` was 0.5.0, the old tool with another API, so an app
  on it must be changed to move to this one.
- 0.6.6 put nothing on npm, whatever its entry below says. npm refused the name
  its browser package had, and the release stopped before the two store
  packages. This release publishes all three.

### Fixed

- When one package fails to publish to npm, a release still tries the others,
  and fails at the end (#747).

## [0.6.6] - 2026-12-29

The browser packages are on npm, and a tab whose database is gone says so.
Patch release: the command line, the memory format, the stash blob and the
mesh wire are unchanged.

### Added

- A release publishes `@smugglr/web`, `@smugglr/zustand` and
  `@smugglr/nanostores` to npm at the workspace's version, beside the crates
  (#738). Each has a README with an example. `@smugglr/zustand` and
  `@smugglr/nanostores` on npm were 0.5.0, from before the rewrite.
- The example `examples/stores`: a zustand store and a nanostores store, each a
  view on a table of a tab's database that syncs with `examples/hono-tab`
  (#745).

### Changed

- `pnpm examples` runs every example's test, and CI runs it for each pull
  request (#745). `examples/hono-multi` can be run now, from its README, and
  the examples are on hono 5, TypeScript 7 and wrangler 4.177.

### Fixed

- `@smugglr/web`'s `open()` waited forever when the worker's script could not
  be loaded. It now rejects with an error that names the script (#736).
- When the worker fails after `open()`, every call waiting on it rejects, and
  so does every later one; before, they waited forever. The tab ends the
  worker and fires no more `table-changed`, and the app calls `open()` again to
  go on (#736).
- A call made after `close()`, or still waiting for its turn when `close()`
  ends the worker, rejects with "the tab's database is closed"; before, it
  waited forever. A sync already running finishes first (#740).
- `examples/hono-multi` let a request with the header
  `authorization: Bearer undefined` in when its `TOKEN` secret was not set. It
  now refuses every request until it is. A Worker copied from the example
  needs the same change (#745).

## [0.6.5] - 2026-12-28

The foreign-key and dates release. Upgrade from 0.6.4, which can lose data
in two ways, both fixed here for the tables a sync carries between places
that enforce foreign keys; Known issues gives what remains of the second.
With `--sync-mode last`, an older edit can replace a newer one when the
steering column holds dates in two styles: 0.6.4 compared them as text, so
of two edits on one day it kept `2026-12-26T08:00:00.000Z` over
`2026-12-26 15:00:00`, in both places. And where foreign keys say
`ON DELETE CASCADE`, deleting a parent can take child rows nobody deleted: a
child moved to another parent before its old one was deleted is lost in the
other place, and a child added in one place under a parent deleted in the
other is lost altogether. Each of these runs says "done" and exits 0. Where
the foreign key names no `ON DELETE` action, 0.6.4 loses nothing in these
cases, but fails with `FOREIGN KEY constraint failed` on every run.

Public Rust types changed shape, though Cargo counts 0.6.5 as compatible with
0.6.4. The Changed section lists them. To stay on 0.6.4, pin every smugglr
crate to `=0.6.4`, or install with
`cargo install smugglr --version 0.6.4 --locked`: 0.6.4's smugglr-sync does
not build against 0.6.5's smugglr-core.

The release also adds a second engine, 2jz-gte, which runs only when the
config names it, beside the one 0.6.4 runs, now named s50; and a one-line
install on Windows. Patch release: with no engine named, the memory format,
the stash blob and the mesh wire are unchanged.

### Added

- `format` in the config, beside `steering`, for all tables or for one, says
  how the steering column's text writes a date, in strftime notation:
  `format = "%d/%m/%Y"` (#727, PR #730). It is needed for any text but
  `YYYY-MM-DD`, alone or with a time and a zone, and a UUIDv7. With one, the
  text is read that way and no other. A format that is not valid, cannot give
  a whole date, or uses `%Z` is a usage error, exit 2, before a place is
  opened.
- The `engine` setting, in the config or the sync options: `s50`, the
  default, or `2jz-gte` (#697, PR #700; #731, PR #733). Any other name is a
  usage error, exit 2, naming both, before a place is opened. s50 reads every
  row of both places on every run and keeps a hash for each. The README's
  Engine section describes both (#720, PR #722). See Known issues before
  naming 2jz-gte.
- 2jz-gte compares the two places directly and keeps one date per table,
  `last_sync`, in the config file, under a heading for the pair (#697,
  PR #700; #724, PR #725; #727, PR #730). With it, a run asks each place for
  the rows from the day before `last_sync`, with those whose value is missing
  or does not sort by time, and works from the rows at or past it. Of two
  copies that differ it keeps the one further on by the steering column,
  under every `--sync-mode`; the mode decides only where there is no order,
  and under `stop` or `last` one such row halts the whole run before a row is
  written. `steering` may name several columns there, comma-separated, so a
  row marked deleted in a column of its own travels as an edit. A table is
  read whole when it has no steering column, when its `last_sync` is missing,
  later than now or not a date, when its steering column has a `format` or is
  a UUIDv7 in the primary key, or when a row's steering value is missing or
  cannot be read, which the record says in a `read whole:` line. smugglr
  changes nothing else in the config. Set `last_sync` back to have rows from
  there on read again, or remove it to have every row read. On 3,500,000 rows
  a sync of 20 changes took 40 ms with the steering column indexed and 664 ms
  without; smugglr adds no index.
- `install.ps1` installs smugglr on Windows x86_64 with `irm <url> | iex`, in
  Windows PowerShell 5.1 and PowerShell 7 (#690, PR #691; #720, PR #722). It
  installs the latest release, or `$env:SMUGGLR_VERSION` with or without the
  `v`. It runs the new binary's `--version` beside its destination before
  replacing `$HOME\.local\bin\smugglr.exe`, so a failure leaves an earlier
  install as it was. When that folder is not on PATH it prints the one
  command that adds it, and changes nothing. A CI job installs the latest
  release with it in both shells on every pull request.

### Changed

- Under `--sync-mode last`, a row changed in both places now stops where
  0.6.4 chose a copy by its text: when only one copy has a steering value, or
  when a value is text smugglr cannot read, such as `03/04/2026`, `v10`, or
  seconds since 1970 stored as text (#727, PR #730). For such text the record
  names the column and gives an example `format` line; `format = "%s"` reads
  seconds. Two styles that name one moment are equal, and stop too.
  Numbers, versions among them, still order as numbers. Sync, retrieve and
  the mesh all read dates this way.
- Public Rust types. In smugglr-core: `record::Table::Stopped` gained `moved`
  (#711, PR #714); `record::Record` gained `read_whole` (#724, PR #725);
  `plan::Plan::Stop` gained `unread`, `plan::plan_steered` takes the steering
  column and its format, `steering::Steering` gained `format` and `formats`,
  `steering::further_on` takes a format and returns an `Option`, and
  `envelope::Here`'s `steering` holds a format too (#727, PR #730).
  `smugglr_sync::Options` and `smugglr::Config` gained `engine` (#697,
  PR #700). smugglr-place's `Place` gained `foreign_keys` (#715, PR #718),
  `select` (#697, PR #700), and `hashes_from` and `values` (#727, PR #730),
  each with a default, so an adapter still builds; and `Place::parents` names
  a table among its own parents when it references itself (#707, PR #708).
- The sync record: a stopped table may carry `moved`, the counts of what it
  wrote while other rows wait, printed as a `moved:` line and omitted from
  the JSON when absent (#711, PR #714). Such a table counts as written, so
  the run exits 4. A dry run prints the counts as `would move:`, though the
  JSON field is still `moved`.
- Replacing a file smugglr keeps, its memory or the config, leaves a symlink
  a symlink, keeps the file's permissions and, where it can, its group, and
  goes through a temporary file no other run uses (#724, PR #725).
- jiff 1.1 is a new dependency, the one reader of dates (#727, PR #730).
- smugglr's crates now ask for each other at exactly their own version
  (`=0.6.5`), so a later release cannot be mixed with this one (#719).
- The scenario `the mesh port is a setting` is removed. It ran a node on the
  real UDP port 31415 and failed on any machine where another program held it
  (#699, PR #704). The mesh still uses 31415 when the config names no port.
- The redundant `#[must_use]` on `exec::run` is removed, which clippy 1.100
  rejects as `double_must_use` (#692, PR #693). A local clippy 1.99 then
  fires `must_use_candidate` there; update the toolchain.

### Fixed

- Two dates in a steering column are compared as moments in time, however
  each is written, so `--sync-mode last` keeps the later edit (#726, #727,
  PR #730). SQLite's `CURRENT_TIMESTAMP` and JavaScript's `toISOString()`
  write the two styles above, so a table that uses both held them. Text with
  no zone is UTC, a number is seconds or milliseconds since 1970, and a
  UUIDv7 is the time in it. smugglr never rewrites a date: a row that moves
  carries the text it had.
- A sync deleted tables in the order it wrote them, parents first. Without a
  cascade, a parent deleted with its children, or after they moved off it,
  was refused on every run; with one, a moved child went with its old parent
  (#707, PR #708). Rows are now written parents before children, and the
  deletes of a table another references wait until every table is written,
  then go children before parents. Rows of one table that reference each
  other are checked when their batch commits, so a reply whose key sorts
  before the row it answers is written. An HTTP-SQL place is sent
  `PRAGMA defer_foreign_keys = ON` for that, only with a table that
  references itself (#712, PR #713).
- A parent's delete, with `ON DELETE CASCADE`, took rows of a table the run
  did not sync in full, and their own children, from the other place (#711,
  PR #714). A parent's deletes are now held while any table that references
  it, directly or through others, is left out by `--table`, stopped, or
  holding a planned write not made or a row read back different. A new row
  refused for a value over the limit holds nothing, since a cascade could
  take nothing of it (#716, #717, PR #718). The record names the held rows
  and the tables they wait for, and the run is not done: exit 3 when nothing
  was written, 4 when other rows were. The first run that syncs those tables
  in full makes the deletes. A table referenced only by ignored tables
  deletes as before; see Known issues.
- A parent deleted in one place while the other pointed a child at it took
  the child with it under a cascade, and without one stopped every run with
  `FOREIGN KEY constraint failed`, naming no row (#715, PR #718). Before
  writing into a place that enforces foreign keys, s50 now looks for each row
  a row references, there and among the rows the run writes there. A row
  whose referenced row is missing is not written, nor is a row beneath it:
  its table stops, naming the row and the referenced table, the parent's
  delete is held, and the run goes on with every other row. Put the parent
  back where it was deleted, or delete the row or point it at a row both
  places hold, and the next run is done. A dry run names the same rows.
- A browser sync wrote and deleted in name order, so a tab with foreign keys
  could be refused on every sync (#712, PR #713). The tab's place now names
  each table's parents from the tab's schema, and a browser sync takes the
  command line's order.
- After a mesh node restarted, a node still running could take its own resent
  change for another machine's under its name, and stop with "two machines
  share the name" (#684, PR #689). A node forgot a change 60 seconds after its
  first send, and an acknowledgement could let a long-resent change leave the
  outbox before the node heard its own copy of the resend. A node now
  remembers a change for 60 seconds from its last send, resends included. In
  memory only: the wire and the outbox files are unchanged.

### Security

- RUSTSEC-2026-0649, RUSTSEC-2026-0650 and RUSTSEC-2026-0659 in serde_json:
  0.6.5 builds with serde_json 1.0.157, and moves serde, serde_core and
  serde_derive to 1.0.230 and pin-project-lite to 0.2.19, off yanked versions
  (#709, PR #710).

### Known issues

- A cascade can still take rows nobody deleted in two cases, as in 0.6.4
  (#734). A parent's delete takes the rows of an ignored table that reference
  it in the other place, even one that has moved to another parent where the
  delete was made (#711, PR #714). And a row pointed at a deleted parent,
  taken by a place that does not enforce foreign keys, can go with that parent
  in the other place (#715, PR #718).
- `smugglr retrieve` and the mesh do not write in foreign-key order; only a
  sync does (#707, PR #708).
- 2jz-gte carries no real deletes. A row removed with `DELETE` stays in the
  other place, and is copied back when it is at or past `last_sync` or its
  table is read whole (#697, PR #700; #724, PR #725). Use s50 when rows are
  deleted with `DELETE`.
- 2jz-gte names a value over a place's limit on the run that refuses it, but
  once `last_sync` is past that row, later runs say "in step" while the
  places differ. An adapter written outside smugglr, without `Place::select`,
  cannot be synced on it once a steering column is named. `--table` with a
  table neither place has says "done" and exits 0, where s50 refuses it
  (#703, PR #723).
- Syncs of different pairs that overlap on 2jz-gte can write over each
  other's `last_sync` (#728). The config stays valid, and the usual cost is
  that the next run reads more rows than it needs. An edit to the config
  saved at that moment can be lost, and, from reading the code, a `last_sync`
  just removed can come back, after which a row stamped behind it is missed.
- 2jz-gte also misses a row stamped behind `last_sync` until its table is
  read whole, does not hold a first sync to `max_wire`, does not name a row
  whose referenced row is gone, so that a place that enforces foreign keys
  refuses it on every run, and is not used by the browser or the mesh (#697,
  PR #700). The way it asks for rows has not been run on a real D1 database
  (#727, PR #730).
- A row in a table that foreign keys reference, deleted and its `UNIQUE`
  value given to another row since the last sync, stops every run with
  `UNIQUE constraint failed`, exit 4, with nothing lost; 0.6.4 could finish
  it (#707, PR #708). The README's Places section gives the way out.
- A table's rows go in batches of 20,000, each its own transaction, so a
  thread of rows referencing each other across batches can stop every run,
  with nothing lost; delete the thread's parent by hand in the other place
  (#707, PR #708). Tables in a foreign-key cycle delete in name order, as in
  0.6.4, and without cascade one can be refused.
- One row stopped in a child, or an edit refused in it, holds every delete of
  its parents, in both places, until it is settled (#711, PR #714; #716,
  PR #718). A sync with `--table` now reads the foreign keys of every table
  both places hold.
- Each table that references another costs a read per chunk of its referenced
  rows, and each stopped row one more (#715, PR #718). A reference that
  matches its parent only by collation, such as `'c9'` to `'C9'` under
  `NOCASE`, within one table, stops for one run, and the next is done. A
  foreign key to columns other than the referenced table's primary key is not
  checked. An HTTP-SQL place asks once per run whether it enforces foreign
  keys and takes an error as yes. D1 answers that question and names its
  foreign keys, refuses a row whose referenced row is missing, and checks a
  batch sent with `PRAGMA defer_foreign_keys = ON` when it commits: run on
  wrangler's local D1 and on a test D1 database.
- A browser tab follows the foreign keys of its own schema, not those only
  the endpoint declares, and rows written to the endpoint are not checked for
  missing references (#712, PR #713; #715, PR #718).

## [0.6.4] - 2026-11-11

The publishing release. The SQLite built into smugglr moves to 3.54.1, past
RUSTSEC-2026-0459, and pushing a version tag now publishes smugglr's eight
crates to crates.io, each with a README. Patch release: direct sync, the
stash blob, the memory format and the mesh wire are unchanged.

### Added

- A release publishes the eight crates to crates.io in dependency order,
  through crates.io trusted publishing (#675, PR #676): smugglr-core,
  smugglr-place, smugglr-memory, smugglr-sync, smugglr-multi, smugglr-mesh,
  smugglr-web, smugglr. It refuses a tag that does not name the version in
  `[workspace.package]`, before anything is published, and skips a crate
  whose version is already there, so a run that failed partway can be re-run.
  Every crate has a README; the smugglr crate's is this repository's.
  RELEASING.md gives the first publish of the six crates not yet on
  crates.io to the operator.

### Changed

- rusqlite 0.41 and migratr 0.3 (#673, PR #674). smugglr builds with Rust
  1.89 or later; it needed 1.88. SQLite links once per build, so migratr
  moves with rusqlite. migratr 0.3 adds foreign key and trigger operations:
  each names its table for a rebuild that `--migratr` carries, and an
  operation this smugglr does not know, at or after a rebuild, stops the
  carry with nothing changed on the place, as raw SQL does.
- The two linear-cost tests that timed a sync and a retrieve with the wall
  clock are deleted; they failed at random on busy shared runners (#677,
  PR #681).
- The test that a local file waits for another writer's lock no longer
  sleeps seven seconds. It checks the connection's busy timeout is 10
  seconds and sees through SQLite's busy handler that the write met the
  held lock (#679, PR #682).

### Security

- RUSTSEC-2026-0459: a SQLite before 3.54.0 can return uninitialized memory
  for a crafted `-wal` file. smugglr bundles SQLite: 0.6.3 bundles 3.53.2,
  and 0.6.4 bundles 3.54.1, through libsqlite3-sys 0.39 (#673, PR #674).

### Known issues

- A mesh node that restarts is taken by the others for a second machine
  under its name, and they stop with "two machines share the name" (#684).
  It is in 0.6.3 too.

## [0.6.3] - 2026-11-08

The exec release. `smugglr exec` runs a migration's statements on a place for
migratr, and only when the statements are the ones the local database ran and
the place is in the shape expected, so migratr's migrate-and-smuggle flow can
carry a schema change to D1 through smugglr. `smugglr sync <a> <b> --discover`
writes nothing and says what two places are and what a sync between them would
meet. A sync now writes a parent's rows before its children's, so a place that
enforces foreign keys, as D1 always does, takes them. Patch release: exec and
`--discover` are additive; direct sync, the stash blob, the memory format and
the mesh wire are unchanged.

### Added

- `smugglr exec <local> <place> --version <v> --up|--down --expect <fp>`
  (#657, PR #664). It reads the batch on stdin and runs it on the place in one
  all-or-nothing batch with the version's ledger row, or its removal for
  `--down`, only when the batch's SHA-256 equals the up or down hash the local
  database recorded and the place's structural fingerprint is the one
  `--expect` names; a down batch needs the local database to have run the down
  first. It prints the place's fingerprint after. `smugglr exec <db> --read`
  prints the schema, the ledger and the fingerprint, and takes no query. A
  D1 place and a file in the same shape have the same fingerprint. A refusal
  exits 3 and leaves the place as it was, a failing statement exits 1 with
  nothing changed, and a usage error exits 2. Exec is for migratr, so
  `--help` does not name it.
- `smugglr sync <a> <b> --discover` (#659, PR #665). It writes nothing and
  prints, first, every finding a sync could not get past: a table over the
  place's limit (50,000,000 bytes for D1), a foreign-key cycle, a shape
  difference. Then, for each place, its identity (for D1, the account and the
  database's uuid), its ledger, its tables with rows and bytes estimated from
  a 1,000-row sample, the copy order, self-references, triggers, views,
  indexes and ignored tables. It exits 3 when a sync would stop and 0
  otherwise; with `--json` the output carries `identity`, `ledger`,
  `blocking` and `shapes_match`. A sync that stops with exit 3 or 5 ends its
  stderr with the `--discover` command for the same two places.

### Changed

- The scenario that checks D1 and a file share one fingerprint runs locally
  on D1's own engine through miniflare, and is no longer tagged network or
  credentialed (#666, PR #667).

### Fixed

- A sync wrote tables in name order, so into a place that enforces foreign
  keys a child table that sorts before its parent failed every row on every
  run. A place now names each table's parents from `pragma_foreign_key_list`,
  and a sync writes parents first. A reference names its parent in any case,
  as SQLite's table names do, so `REFERENCES Org(id)` names the
  table `org` (#652, PR #656).
- `smugglr --version` and `-V` print the version and exit 0. They exited 2
  with the usage text, and only a bare `smugglr` printed the version; migratr
  checks `smugglr --version` before it uses exec (#662, PR #663).
- The linear-cost tests compare ten times the rows against a limit of thirty
  times as long, counting the quickest of three smaller runs, so a runner's
  noise no longer fails linear code; the larger run has a deadline, so a scan
  per row fails in about a minute instead of running to the job's time limit
  (#648, PR #649).

## [0.6.2] - 2026-11-05

The D1 schema release. `smugglr sync <local> <place> --migratr [dir]` carries
a migratr migration from a local database to a place such as D1, with no
wrangler: the first run syncs, snapshots the local database, checks the
snapshot, runs the migration locally and stops for the person to check it; the
second run carries it and syncs. Tested against real D1 with an added column,
a rebuild of a table with two tables beneath it, and a place that changed
during the check. Patch release: direct sync, the stash blob, the memory
format and the mesh wire are unchanged.

### Added

- `--migratr [dir]` and a `[migratr]` config section holding `dir` and `safe`
  (#639). With `safe` on, the default, a place that changed since the snapshot
  stops the carry and names the rows, and nothing changes on it. A migration
  that rebuilds a table drops and makes again that table and every table that
  references it on the place, then sends their rows with the local database
  winning. A place with tables and no ledger, whose shape matches, has its
  ledger recorded and runs nothing. A stopped run exits non-zero.
- A table keyed `INTEGER PRIMARY KEY` syncs (#641). The record names it once
  with a link to `docs/integer-keys.md`, which draws what two places handing
  out the same key do to each other. Under `--sync-mode last` such a table
  still stops.
- A mesh row too large for one datagram crosses in parts, and every sync names
  a value over the limit (#600).
- `smugglr mesh remove <node>`, the name check, and the batch check (#628). A
  node away past the sunset takes a stash from a peer over the mesh (#630).

### Changed

- `_migratr_migrations` is ignored by every sync, without being listed. A
  database's ledger is written only by the migrations it ran (#642).
- After a carry the place's ledger holds the local database's `applied_at`
  values, so the two ledgers match (#642).
- An edit made to the local database during the check reaches the place on
  the carry (#642).
- The mesh's default port is 31415 (#605).

### Fixed

- A place holding tables the config ignores matched no local shape, so every
  `--migratr` carry stopped. The checks now leave out what the sync leaves
  out, and a rebuild that would drop an ignored table stops first (#644).
- `install.sh` is back, for the archives the release publishes (#636).
- A whole retrieve decides a row changed here and in the blob by
  `--sync-mode`, and names it (#608).
- Mesh: a conflict kept under `--sync-mode last` lands (#613); a change resent
  to an acknowledging peer backs off (#617); changes a heard peer holds leave
  the send window (#616); the record names a peer that stopped acknowledging
  (#615); a peer named by host name is looked up at each announcement (#621);
  a change with every part acknowledged has time to be decided (#632).

### Known limits

- D1 refuses a query result over 50 MB, and smugglr reads a D1 table in one
  query, so a table whose rows come to more than that stops the sync with exit
  3 and nothing written. Ignore it and move it another way until reads come in
  pages.
- A rebuild of a table that a table in the ignore list references stops before
  anything is dropped.

## [0.6.1] - 2026-10-26

The mesh release. `smugglr mesh <place> --key-file <path>` keeps a SQLite
database in step with every machine on the local network that holds the same
key, with nobody in charge: each node finds its own changes as they happen,
sends each as a signed, sealed UDP datagram to the peers it has heard, and
applies what it hears through the same decision path as sync. 0.6.0 wrote the
mesh down as a protocol; 0.6.1 builds it, and adds `--replay` so a change
dropped past its sunset can be decided again from the command line. Patch
release: the mesh fills the `--sync-type mesh` slot 0.6.0 reserved; direct
sync, the stash blob and the memory format are unchanged, and the mesh's own
state lives in new files beside them.

Not in 0.6.1 (#521): a node back from longer than the sunset does not catch
up by itself, and instead prints the `smugglr stash` and `smugglr retrieve`
commands that do it; there is no `smugglr mesh remove`; and nothing checks
for two machines with one name, which ignore each other as themselves. Limits
of the mesh as built (#520): a previous key stays accepted for as long as it
is in the key file, since nothing retires it; a row too large for one
datagram (about 9 KB on macOS, the system's limit) is refused loudly, named
with the stash-and-retrieve catch-up, rather than sent; and the check that
the key file is readable only by its owner runs on unix only.

### Added

- **`smugglr mesh`** (PR #593, #520): `smugglr mesh <place> --key-file <path>
  [--sync-mode stop|last]`, also reachable as `smugglr sync <place>
  --sync-type mesh`, runs one node until stopped. A node is named by its
  machine's name and listens on the UDP port in the `port` setting (31337 when
  not set). It announces itself by broadcast every 10 seconds, and to the
  addresses in the `peers` setting on a network that carries no broadcast;
  its peers are the nodes it hears under the shared key, and there is no
  member list. A node finds its own changes by comparing each row's hash with
  its last hash per key, and sends each change unicast to every peer it
  knows, sealed with XChaCha20-Poly1305 under a key derived from the shared
  key apart from the one that signs. A change it hears is decided by
  smugglr-core's one decision path and written through the place, at most
  20,000 changes per table in one transaction, then acknowledged to its maker
  and echoed by broadcast once unless others already did. The maker resends
  unicast to each peer that has not acknowledged until every one has or the
  sunset passes: at once for a copy a peer skipped, within 300 ms for a peer
  that is acknowledging, and on a 10 to 160 second doubling for a silent one.
  Unacknowledged changes wait in an outbox in smugglr's own files and survive
  a restart; at the `backpressure` setting (6 MB when not set) the node takes
  no new changes until acknowledgements empty half the outbox. The record
  names every change a node holds, stops or drops, once. `--sync-mode source`
  and `target` are refused, since a mesh has no source or target.
- **`smugglr mesh keygen`** (PR #593, #520): `smugglr mesh keygen --key-file
  <path>` writes a new key at the end of the key file, creating the file when
  there is none. The file holds one base64 key per line, newest last; a node
  sends under the newest, opens datagrams under the newest key and the one
  before it (older keys in the file do not open), and answers a peer in the key
  it speaks, so appending a key rotates to it. A
  key is never written to output or errors, only its id. A key file that its
  group or others can read is refused, on unix.
- **`--replay <change hash>` on `smugglr mesh` and `smugglr retrieve`** (PR
  #595, #523): a mesh node keeps each change it drops past its sunset, the
  envelope and its values, in a dropped log in its journal, and names each
  drop by its change hash. `smugglr mesh <place> --key-file <path> --replay
  <hash>` decides that change again on this node with a fresh sunset,
  overriding its drop, prints what came of it and exits; what it writes goes
  out on the node's next run. `smugglr retrieve <place> --key-file <path>
  --node <name> --replay <hash>` does the same from multi's dropped log and
  takes no blob. An unknown hash is a usage error, exit 2.
- **The mesh settings** (PR #593, #520): config gains `port`, the mesh's UDP
  port; `backpressure`, the most the outbox holds, in bytes or as text like
  `max_wire`; and `peers`, addresses as `host` or `host:port` that a node
  announces itself to where broadcast does not reach.
- **A node back from past the sunset says so** (PR #593, #520): a node notes
  when it last ran, and started after being away longer than the sunset (the
  `graveyard` setting), it prints how long it was away, that changes made
  meanwhile may not reach it, and the `smugglr stash --whole` and `smugglr
  retrieve` commands that catch it up, then keeps running for new changes.

### Changed

- **`--sync-type multi` with `--sync-mode source` or `target`** (PR #595,
  #523): `smugglr sync` exits 2 naming `stop` and `last` as the modes multi
  takes, rather than saying only that multi is not built. `--sync-type hub`
  and `multi` remain unbuilt.

### Fixed

- **The README names the release archives as published** (PR #592, #591):
  the install section names `smugglr-<target>.tar.gz` for the four unix
  targets and `smugglr-x86_64-pc-windows-msvc.zip` for Windows, the files the
  GitHub release carries.

## [0.6.0] - 2026-10-25

The greenfield release. smugglr 0.6.0 is a new engine, rebuilt from service
design and specification rather than from the 0.5 code (#529), so this entry
describes what 0.6.0 does, not how it differs from 0.5. It keeps two SQLite
databases in step: `smugglr sync <source> <target>` decides each row from its
hash and what the pair last agreed, writes only where a row is still as it was
read, reads every write back before calling the run done, and survives being
cut off at any point. The same engine runs in a browser tab as `@smugglr/web`,
and a person's own devices can be kept in step through blobs with `smugglr
stash` and `smugglr retrieve`. Hub, multi and mesh sync types are not in this
release: `--sync-type hub`, `multi` and `mesh` exit 2 saying they are not built
yet, and the mesh exists only as a written protocol. Minor release: a new
architecture and a new command line; nothing of 0.5's commands, plugins or
packages carries over.

### Added

- **One row hash, native and in WebAssembly** (PR #532, #499; PR #547, #534;
  PR #572, #524): every row is hashed as BLAKE3 over each column's SQLite
  `quote()` text, each prefixed with its byte length, kept to 16 bytes. The
  hash is computed where the data lives, so a place returns keys and hashes
  and sends row values only for the keys the engine asks for. A known-answer
  test pins the algorithm, and a Playwright scenario shows the browser's
  SQLite hashing 2^53+1, the i64 bounds, NULL, empty text and an empty blob
  exactly as native does.
- **`smugglr sync <source> <target>`** (PR #536, #501; PR #541, #515; PR #542,
  #509; PR #533, #500): smugglr keeps each key's last agreed hash per table in
  its config directory, one folder per pair of places, and turns each place's
  difference from that memory into a change decided through one decision path:
  a change already applied is skipped, one whose starting hash matches the row
  is applied, and the rest wait. A write applies only where the row is still
  at the hash it was read with, so a row edited mid-run is decided again on
  the next run rather than overwritten. A local file and an HTTP-SQL service
  take each write batch in one transaction; D1's REST API offers none, so a
  D1 batch that fails part-way can leave earlier rows written, and the journal
  and read-back cover it. Rows are read, journaled, written and read back
  20,000 at a time, each step its own transaction, so another connection
  waits for one chunk rather than the whole sync, and the cost of a sync or a
  retrieve grows linearly with the rows it writes (PR #581, #577; PR #584,
  #580). Flags:
  `--dryrun`, `--json`, `--sync-type direct` (the only type built),
  `--sync-mode`, `--table <name>` (repeatable) and `--watch [seconds]` (60 by
  default; `--watch 0` is refused, PR #559, #558).
- **`--sync-mode stop|source|target|last`** (PR #537, #509; PR #552, #510): a
  row changed in both places stops its table and is named (`stop`, the
  default), or the source's or target's copy is kept and recorded as an
  overwrite. `last` keeps the copy whose steering column is further on, by
  SQLite's own ordering; the column is set in config once or per table, and a
  table with none, or without the named column, is refused before any row is
  read. A stop stops only its table.
- **Places: a local file, any HTTP-SQL service, and Cloudflare D1** (PR #535,
  #503; PR #544, #504; PR #557, #555): a place is any SQLite database smugglr
  can reach behind the `Place` interface, so anyone can write an adapter. A
  bare path or `file://` opens a local file; `http://` and `https://` open an
  HTTP-SQL service over rustls, with integers beyond 2^53 and blobs carried
  without loss; `d1://<name>` reaches D1 through an adapter over its REST API,
  with the account and token from `CLOUDFLARE_ACCOUNT_ID` and
  `CLOUDFLARE_API_TOKEN`, and a malformed D1 answer stops the run rather than
  reading as empty. Another engine, such as `postgres://`, is refused with
  "smugglr keeps SQLite in step with SQLite."
- **A run is done only when its writes read back** (PR #538, #511): after
  writing a table, smugglr reads back each row it wrote and hashes it; a row
  that does not match stops the table, which keeps its old memory.
- **The journal: an interrupted run does no harm** (PR #540, #502; PR #584,
  #564): while a run writes, smugglr flushes one journal line per row before
  writing it, and the next run finishes a cut-off run first. Memory is saved
  durably across a power cut. A measurement kills the binary with SIGKILL at
  random points over 2,000 runs. A local file waits up to 10 seconds for
  another connection's write lock.
- **Runs stop before reading when they cannot be safe** (PR #549, #506; PR
  #548, #507): any difference in column names, types or order between the two
  places stops the run before a row is read, and smugglr never writes a shape.
  A table whose database hands out its own keys (an INTEGER rowid key) stops
  with a why, since two places would give one key to two rows; a random unique
  key such as UUIDv7 syncs.
- **The first sync says what it cannot see** (PR #551, #508; PR #570, #563): a
  pair with no memory records `first_sync` true and `deletes_seen` false, and
  copies a row on one side only as new. It weighs itself first, and over
  `max_wire` (100 MB by default) it writes nothing, names `smugglr stash` then
  `smugglr retrieve`, and exits 5. A first sync records the agreed baseline
  for every table, including one that stops.
- **Ignored tables** (PR #550, #505): `sqlite_*` tables are always ignored,
  and config lists more with `*` and `?` wildcards. An ignored table is never
  read, written, hashed or sent, and the record names it.
- **The record and exit codes** (PR #539, #512; PR #553, #513; PR #554, #514):
  every run returns a record, as text or JSON, of what moved per table and
  why anything stopped; inside a program `smugglr::sync` returns the same
  record, and a stop is a record, not an error. The CLI exits 0 when done or
  previewed, 2 on a usage error, 3 when it stopped before writing, 4 when it
  wrote something and is not done, and 5 when the run is too much for the
  wire.
- **`smugglr stash` and `smugglr retrieve`** (PR #574, #519; PR #568, #517;
  PR #571, #569; PR #573, #518): stash writes one blob of signed envelopes,
  the rows changed since the device's last stash (or every row with
  `--whole`), and retrieve applies blobs in any order. Each envelope is signed
  with BLAKE3 keyed by a shared key from `--key-file` and decided through the
  same decision path as sync; a transaction applies all or none. Every change
  has a sunset, the graveyard window (12 hours by default, `graveyard` in
  config); past it the change is dropped, and a delete's tombstone is kept
  that long. The bucket, the device list and crossing off are the app's;
  `examples/hono-multi` shows one way on Cloudflare R2.
- **`@smugglr/web`, the engine in a browser tab** (PR #575, #525; PR #578,
  #567): `open()` opens the tab's own SQLite database on OPFS in a worker,
  runs the app's schema, and syncs it with an endpoint the app names over the
  same direct-sync engine the CLI runs. It offers `sync()`, `stash()`,
  `retrieve()` and `replay()`, runs one sync at a time per database across
  the origin, and announces changed tables on a BroadcastChannel.
  `@smugglr/web/engine` loads the engine inside a Cloudflare Worker, and
  `examples/hono-tab` is a Hono Worker that answers a tab's place operations
  over D1 for the signed-in person's rows only. The JavaScript packages are
  not published to npm in this release; they live in the repository and
  install from `pnpm pack`.
- **`@smugglr/nanostores` and `@smugglr/zustand`** (PR #576, #565): each makes
  a store a view on one table of the tab's database. A change in the store is
  written as its row; a refused write puts the key back and reports to
  `onError`; a sync reloads only the keys it changed and never overwrites a
  change the app made meanwhile. In a server render neither touches the tab.
- **The mesh protocol, written** (PR #528, #527): `docs/mesh-protocol.md`
  specifies the wire protocol smugglr mesh will carry. The mesh itself is not
  built.

### Removed

- **The 0.5 implementation** (#529): every 0.5 command not listed above
  (`push`, `pull`, `diff`, `status`, `snapshot`, `snapshots`, `restore`,
  `broadcast`, `migrate` and the `watch` command), the plugin SDK, the
  `smugglr-http-sql` plugin and the `smugglr` npm package are gone. `stash`
  and `retrieve` keep their names but are rebuilt on the signed envelope. The
  prior code stays in git history through commit `1ff0b75`.

### Security

- **TLS advisories** (PR #561, #560): rustls-webpki 0.103.16 and webpki-roots
  1.0.10 take the fixes for RUSTSEC-2026-0382 and RUSTSEC-2026-0381 on the
  path that reaches https places and D1.
