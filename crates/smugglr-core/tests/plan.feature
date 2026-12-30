# Generated from the legion requirement. Do not hand-edit this file.
Feature: what changed, from each key's last hash per pair, and --sync-mode (FR-SMUGGLR-072, FR-SMUGGLR-067)

  @criterion-01a14bed-60a6-78b2-99ee-8f1fa96b7d2a @module-smugglr-core
  Scenario: the mismatched row is named
    Given a target that keeps a written row differently from how it was written
    When the agent runs smugglr sync --json on the source and that target
    Then the record names that row's table and key
