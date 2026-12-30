# Generated from the legion requirement. Do not hand-edit this file.
# FR-SMUGGLR-081 rev 3 holds the scenarios of a first sync's baseline.
# FR-SMUGGLR-071 rev 15 holds the scenarios of a service's answers.
Feature: one sync between two places, with places and memory as they are

  @criterion-01a14bed-7cc2-7a31-be37-6083dd3bd3e7 @module-places
  Scenario: anyone can write an adapter
    Given an adapter written outside smugglr for a service smugglr does not know, and a local file with rows that service lacks
    When a program syncs the file with that service through the adapter
    Then the service holds the same rows as the file

  @criterion-01a14bed-813e-7e03-9baf-8896024303dc @module-memory
  Scenario: a row committed mid-run is kept
    Given two places with no steering column, and a row committed into the source while a run is reading
    When that run ends and the agent runs smugglr sync on them again
    Then the target holds that row

  @criterion-01a14bed-813e-7e03-9baf-88ad4ffb34a7 @module-memory
  Scenario: a clock behind loses nothing
    Given two places synced before, the target's clock 60 seconds behind, and a row since added to the target
    When the agent runs smugglr sync on them
    Then the source holds that row

  @criterion-01a14c16-945a-78c1-8bac-db98708c7c59
  Scenario: Over 200 smugglr sync runs with clocks agreeing, 0 rows, deletes or edits are lost
    Given two local files with no steering column, keyed in order, whose writers' clocks agree
    When the agent runs smugglr sync on them 200 times, with inserts, edits and deletes on both sides between runs
    Then against the reference, 0 rows are lost, 0 deletes undone and 0 edits lost

  @criterion-01a14c16-945a-78c1-8bac-dba83684cc59
  Scenario: Over 200 smugglr sync runs with one place's clock 60 s behind, 0 rows, deletes or edits are lost
    Given two local files with no steering column, keyed in order, the target's writer's clock 60 seconds behind
    When the agent runs smugglr sync on them 200 times, with inserts, edits and deletes on both sides between runs
    Then against the reference, 0 rows are lost, 0 deletes undone and 0 edits lost

  @criterion-01a14c16-945a-78c1-8bac-dbb061c8b66b
  Scenario: Over 200 smugglr sync runs on tables with random 64-bit keys, 0 rows, deletes or edits are lost
    Given two local files with no steering column, keyed by random 64-bit keys, whose writers' clocks agree
    When the agent runs smugglr sync on them 200 times, with inserts, edits and deletes on both sides between runs
    Then against the reference, 0 rows are lost, 0 deletes undone and 0 edits lost

  @criterion-01a14c16-945a-78c1-8bac-dbc8cf2efbf1
  Scenario: Over 200 smugglr sync runs with rows committed while a run reads, 0 rows, deletes or edits are lost
    Given two local files with no steering column, keyed in order, whose writers' clocks agree
    When the agent runs smugglr sync on them 200 times, with inserts, edits and deletes on both sides between runs, and rows committed into the source while each run reads
    Then against the reference, 0 rows are lost, 0 deletes undone and 0 edits lost
