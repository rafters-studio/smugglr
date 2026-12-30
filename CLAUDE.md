# smugglr

## Tests

- **A story for each behaviour.** A `.feature` file tells one whole story of
  someone using smugglr, step by step, through the binary or the package they
  use. It may cover many acceptance criteria, and carries the tag
  `@criterion-<id>` of each.
- **A unit only for logic no story can show**, such as the row hash, reading
  dates or the order of pages.
- **A new test belongs to a story, or it is not written.** What a change adds
  is a step of the story it belongs to.
- **Break it before deleting a test.** What the test guards is broken on
  purpose, and a story or a unit that stays must fail. If none does, the story
  gains the step.

The stories are those of #764. Scenarios cut smaller are from before them, and
go as each story replaces them.

- **Generated, never hand-edited.** Every `.feature` file is generated from
  the legion requirement and starts with a comment saying so. To change a
  scenario, change the requirement and regenerate.
- **Where they live.** In the `tests/` of the crate the story is told through,
  in a file named for the story, such as `tests/week_of_selling.feature`, with
  its steps in `tests/steps/week_of_selling.rs`.
- **Runner.** rstest-bdd (`rstest-bdd`, `rstest-bdd-macros`, and their
  required peer `rstest`, all workspace dev-dependencies), so scenarios run as
  ordinary tests under `cargo test` with no separate runner or CI workflow.
- **One runner per crate.** Each crate's `tests/scenarios.rs` calls
  `scenarios!("tests")`, which finds every `.feature` file under `tests/` and
  emits one test per scenario. Step definitions are registered per test binary,
  so a crate's steps must compile into its `tests/scenarios.rs` (directly or
  through a `mod` it declares). A runner with no `.feature` files yet runs zero
  tests; a new crate adds its own runner.
- **Unbound steps fail.** A scenario step with no matching step code fails
  `cargo test`, and the failure names the feature file and the scenario.
- **New files are picked up.** On its own, Cargo does not notice a newly added
  `.feature` file. Each crate with a runner has a `build.rs` that prints
  `cargo::rerun-if-changed=tests`, so adding or removing a file rebuilds the
  runner. A new crate's runner needs the same `build.rs`.

## Merging

The merge queue does not wait for the test jobs: its required checks are only the fast ones, so a PR can merge with its tests still running, and main goes red after. Before `legion pr merge`, run `gh pr checks <n>` and enqueue only when `test (ubuntu-latest)`, `test (macos-latest)` and `test (windows-latest)` have passed on the PR's head.

## Traces

A defect's issue traces to a requirement with the criteria it serves, `- FR-SMUGGLR-078 [criteria: <id>, <id>]`, so `legion verify` judges only those; a bare trace asks for every criterion of the requirement. The ids are under `verification.criteria` in `legion document view <id> --json`, not at the top of the document. With none that fit, use `- None -- <why>` and verify against the issue's own criteria.

## The mesh sweep

A change to how a mesh node decides, settles, resends or catches up runs `xtask/sweep` before its PR, and the PR carries the table. Silent rows and rows back must be 0. See xtask/sweep/README.md. Two-node tests do not find what it finds.
