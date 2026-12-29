# hono-multi

A person's own devices kept in step by `smugglr stash` and `smugglr retrieve`,
through a bucket the app owns. The hub never holds this data. smugglr makes
and applies blobs; the bucket, the device list, crossing off, keys and new
devices are app code, and this Worker (`src/index.ts`, Hono on Cloudflare
Workers with an R2 bucket) is one way to write them.

## The bucket

One R2 object per blob, under `blobs/`, and `devices.json`, the device list.
Each blob object keeps, beside the blob, its targets and the devices that have
crossed it off.

## Run it

The devices run the `smugglr` binary; [the repository's README](../../README.md#install)
says how to install it. The Worker uses no smugglr package. This example is
tested against the binary built from this repository, which needs Rust's
`cargo`, and `bash`, `curl`, `openssl` and `sqlite3`:

```sh
pnpm install
pnpm typecheck
pnpm test
```

`pnpm test` builds the binary, runs every command below in order, against
`wrangler dev` with a local R2 bucket, and compares what each prints with what
is shown here. No Cloudflare account is needed.

By hand, the word before each `$` is the folder the command runs in:
`hono-multi` is this example, and the devices are folders in any one folder of
yours. `$TOKEN` is a token you choose, and `$APP` is the address `wrangler dev`
prints.

```console
hono-multi$ pnpm exec wrangler dev --var TOKEN:$TOKEN
```

The devices share one key, and each has a database with the same tables:

```console
$ mkdir laptop phone tablet
$ openssl rand -hex 32 | tee laptop/multi.key phone/multi.key > tablet/multi.key
laptop$ sqlite3 ./notes.db "CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT)"
laptop$ sqlite3 ./notes.db "INSERT INTO notes VALUES ('n1', 'milk'), ('n2', 'bread')"
phone$ sqlite3 ./notes.db "CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT)"
```

On Cloudflare, `TOKEN` is a Worker secret. Without it the Worker refuses every
request with 401. Set it with:

```sh
pnpm exec wrangler secret put TOKEN
```

## The device list

```console
phone$ curl -X PUT -H "authorization: Bearer $TOKEN" $APP/devices/phone
["phone"]
laptop$ curl -X PUT -H "authorization: Bearer $TOKEN" $APP/devices/laptop
["phone","laptop"]
```

Each device names every other device as a target when it stashes.

## Stash

`$BLOB` is the file name of the blob the last stash wrote.

```console
laptop$ smugglr stash ./notes.db ./outbox --key-file ./multi.key --node laptop --target phone
./outbox/<millis>-<hash>.blob
laptop$ curl -X PUT -H "authorization: Bearer $TOKEN" --data-binary @./outbox/$BLOB \
    "$APP/blobs/$BLOB?targets=phone"
```

## Retrieve, then crossing off

```console
phone$ curl -H "authorization: Bearer $TOKEN" $APP/blobs/for/phone
[{"name":"$BLOB","crossed":[]}]
phone$ curl -H "authorization: Bearer $TOKEN" --create-dirs -o ./inbox/$BLOB \
    $APP/blobs/$BLOB
phone$ smugglr retrieve ./notes.db ./inbox --key-file ./multi.key --node phone --json
{
  "status": "done",
  "first_sync": false,
  "deletes_seen": true,
  "tables": {
    "notes": {
      "status": "moved",
      "to_target": 2,
      "to_source": 0,
      "deleted_in_target": [],
      "deleted_in_source": [],
      "overwritten_in_target": [],
      "overwritten_in_source": []
    }
  },
  "ignored": [],
  "targets_remaining": []
}
phone$ sqlite3 ./notes.db "SELECT * FROM notes"
n1|milk
n2|bread
```

When the record's status is `done`, the device crosses itself off:

```console
phone$ curl -X POST -H "authorization: Bearer $TOKEN" \
    $APP/blobs/$BLOB/cross-off/phone
{"deleted":true,"left":[]}
phone$ curl -H "authorization: Bearer $TOKEN" $APP/blobs/for/phone
[]
phone$ curl -H "authorization: Bearer $TOKEN" $APP/blobs/$BLOB
not found
```

Crossing off is the app's marker, not smugglr's: pass the devices already
crossed off to `smugglr retrieve --crossed-off <name>` and the record names
the targets that remain. A blob with no targets left is deleted. A blob that
is not done stays listed for the device, which retrieves it again with what
arrives next; blobs apply in any order.

## A new device, or one away past the sunset

A new device has the same tables, empty, and adds itself to the list:

```console
tablet$ sqlite3 ./notes.db "CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT)"
tablet$ curl -X PUT -H "authorization: Bearer $TOKEN" $APP/devices/tablet
["phone","laptop","tablet"]
```

Any device that stayed in step makes a
whole stash for it, and it retrieves that:

```console
laptop$ smugglr stash ./notes.db ./outbox --key-file ./multi.key --node laptop --target tablet --whole
./outbox/<millis>-<hash>.blob
laptop$ curl -X PUT -H "authorization: Bearer $TOKEN" --data-binary @./outbox/$BLOB \
    "$APP/blobs/$BLOB?targets=tablet"
tablet$ curl -H "authorization: Bearer $TOKEN" $APP/blobs/for/tablet
[{"name":"$BLOB","crossed":[]}]
tablet$ curl -H "authorization: Bearer $TOKEN" --create-dirs -o ./inbox/$BLOB \
    $APP/blobs/$BLOB
tablet$ smugglr retrieve ./notes.db ./inbox --key-file ./multi.key --node tablet
smugglr sync: done
  notes: moved, 2 to target, 0 to source, 0 deleted in target, 0 deleted in source, 0 overwritten in target, 0 overwritten in source
  targets remaining:
tablet$ curl -X POST -H "authorization: Bearer $TOKEN" \
    $APP/blobs/$BLOB/cross-off/tablet
{"deleted":true,"left":[]}
```

The same goes for a device away longer than the sunset (the `graveyard`
setting): it keeps its own changes since its last stash and takes the whole
stash's rows and graveyard for everything else.
