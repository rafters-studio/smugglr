#!/usr/bin/env bash
# Publishes @smugglr/web, @smugglr/zustand and @smugglr/nanostores to npm for
# the tag in GITHUB_REF_NAME, from release.yml. pnpm authenticates with npm
# trusted publishing, so there is no token here.
set -euo pipefail
cd "$(dirname "$0")/.."

packages="web zustand nanostores"

# Refuse before anything is published: the tag must name every version.
for package in $packages; do
  version="$(jq -r .version "packages/$package/package.json")"
  if [ "$GITHUB_REF_NAME" != "v$version" ]; then
    echo "::error::tag $GITHUB_REF_NAME does not match @smugglr/$package version v$version"
    exit 1
  fi
done

on_npm() {
  [ "$(pnpm view "$1" version 2> /dev/null)" = "${1##*@}" ]
}

# A package whose version is already on npm counts as published, so a run
# that failed partway can be re-run and publishes only what is missing. A
# lookup that fails counts as not published: the publish is attempted, and
# when npm refuses it, a second lookup says whether the version was there.
version="${GITHUB_REF_NAME#v}"
for package in $packages; do
  release="@smugglr/$package@$version"
  if on_npm "$release"; then
    echo "$release already on npm, skipping"
    continue
  fi

  echo "publishing $release"
  if pnpm --dir "packages/$package" publish --no-git-checks; then
    continue
  fi
  if on_npm "$release"; then
    echo "$release was already published; treating as success"
    continue
  fi
  echo "::error::publish failed for $release"
  exit 1
done
