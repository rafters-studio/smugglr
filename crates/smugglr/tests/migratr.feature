# Generated from the legion requirement. Do not hand-edit this file.
Feature: --migratr carries a migration from a local database to a place (FR-SMUGGLR-083)

  @criterion-01a1aa82-c6d0-7509-989e-403d4e1eda5d @module-smugglr
  Scenario: safe verifies the snapshot against the local database
    Given a local database and a place in step
    And a snapshot that comes out differing from the local database
    When the agent runs smugglr sync on them with --migratr
    Then the run stops saying the snapshot does not match
    And the local database has not run the migration
