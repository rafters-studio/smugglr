# Releasing smugglr

Pushing a tag `vX.Y.Z` runs `.github/workflows/release.yml`. It builds the
`smugglr` binary for each target onto a draft GitHub release, then publishes
the crates to crates.io and the browser packages to npm, side by side.

The eight crates go in dependency order:

smugglr-core, smugglr-place, smugglr-memory, smugglr-sync, smugglr-multi,
smugglr-mesh, smugglr-web, smugglr.

It refuses a tag that does not match the version in `[workspace.package]` of
`Cargo.toml`, skips a crate whose version is already on crates.io, and
authenticates with crates.io trusted publishing.

The three packages are `smugglr`, from `packages/web` with its engine built for
release, `@smugglr/zustand` and `@smugglr/nanostores`. Every tag publishes all
three, with no operator step: each has `release.yml` as its trusted publisher
on npm. `.github/publish-npm.sh` refuses a tag that does not match the version
in each one's `package.json`, skips a package whose version is already on npm,
and publishes the rest with pnpm. One that fails does not stop the others, and
the job fails at the end.

The release PR sets the new version in `Cargo.toml` and in
`packages/web/package.json`, `packages/zustand/package.json` and
`packages/nanostores/package.json`. `cargo test` fails while one differs.

Before the tag is pushed, run every example's test on the release commit:

```bash
pnpm install --frozen-lockfile
pnpm --dir packages/web exec playwright install chromium-headless-shell
pnpm examples
```

It runs each folder in `examples/` against the packages packed and the binary
built from that commit, and fails if one fails or has no test. CI runs it on
each pull request. Do not push the tag while it fails.

## First publish to crates.io: the operator's

crates.io trusted publishing can only be configured for a crate that already
exists, so the first publish of each crate is done by the operator with
`cargo publish`, not by `release.yml`. smugglr and smugglr-core are on
crates.io; these six are not:

- smugglr-place
- smugglr-memory
- smugglr-sync
- smugglr-multi
- smugglr-mesh
- smugglr-web

The first release this covers is 0.6.4. 0.6.3 cannot be published by this
procedure: its tag was pushed before `release.yml` had a publish job.

For 0.6.4, after the release PR merges and before its tag is pushed:

1. Check out that release commit cleanly, so what is published matches the
   tag:

   ```bash
   git fetch origin
   git checkout --detach <release commit>
   git status --porcelain    # empty
   ```

2. Logged in with `cargo login`, publish all eight in dependency order. The
   six new crates need smugglr-core at the same version on crates.io, so
   smugglr-core goes first:

   ```bash
   cargo publish -p smugglr-core
   cargo publish -p smugglr-place
   cargo publish -p smugglr-memory
   cargo publish -p smugglr-sync
   cargo publish -p smugglr-multi
   cargo publish -p smugglr-mesh
   cargo publish -p smugglr-web
   cargo publish -p smugglr
   ```

3. For each of the eight crates on crates.io, add a trusted publisher:
   repository `rafters-studio/smugglr`, workflow `release.yml`.

4. Push the tag on that same commit:

   ```bash
   git tag -s v0.6.4 -m "smugglr 0.6.4" <release commit>
   git push origin v0.6.4
   ```

   The release run builds the binaries, finds all eight crates already
   published, and skips them.

Every later release needs no operator step for the crates: pushing its tag
publishes them.

## A run that fails partway

If a release run fails partway through publishing, re-run it:

```bash
gh run rerun <run id> --failed
```

It publishes only the crates whose version is not yet on crates.io, and the
packages whose version is not yet on npm.
