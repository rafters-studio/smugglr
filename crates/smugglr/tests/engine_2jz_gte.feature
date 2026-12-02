# Generated from the legion requirement. Do not hand-edit this file.
# FR-SMUGGLR-087 rev 2 holds the 2jz-gte engine's scenarios; these are the criteria #697 traces to.
Feature: the 2jz-gte engine compares the two places and keeps one cursor per table, beside b48 (FR-SMUGGLR-087)

  @criterion-01a233fe-6375-7f49-a53b-2654cae5ffa4 @module-sync
  Scenario: rows added and edited in the source reach the target
    Given two places synced on the 2jz-gte engine, with a steering column named
    And rows are then added and edited in the source
    When the agent runs smugglr sync on them
    Then the record says those rows moved to the target
    And both places hold the same rows

  @criterion-01a233fe-6376-725b-8f82-fd1f1104e4cc @module-sync
  Scenario: rows added and edited in the target reach the source
    Given two places synced on the 2jz-gte engine, with a steering column named
    And rows are then added and edited in the target
    When the agent runs smugglr sync on them
    Then the record says those rows moved to the source
    And both places hold the same rows

  @criterion-01a233fe-6377-7995-8341-9666dfe65b95 @module-sync
  Scenario: of two rows that differ the one further on is kept
    Given two places synced on the 2jz-gte engine, with a steering column named
    And one row is edited in both places, later in the target by its steering column
    When the agent runs smugglr sync on them
    Then both places hold the target's copy of that row

  @criterion-01a233fe-6379-7702-a3f5-f7f35edc4e88 @module-sync
  Scenario: rows that differ with no order halt the whole run
    Given two places on the 2jz-gte engine with no steering column named
    And one orders row differs between them and a products row is in the source only
    When the agent runs smugglr sync on them
    Then the record names orders as stopped
    And no row of any table was written

  @criterion-01a233fe-637a-76c8-9015-19d6935d4d1d @module-sync
  Scenario: the sync mode decides rows that differ with no order
    Given two places on the 2jz-gte engine with no steering column named
    And one row differs between them
    When the agent runs smugglr sync on them with --sync-mode source
    Then both places hold the source's copy of that row

  @criterion-01a233fe-637b-7bee-bfad-bb15ded6ab36 @module-sync
  Scenario: nothing is kept between runs but a cursor for each table
    Given two places synced on the 2jz-gte engine, with a steering column named
    When the agent looks at what smugglr keeps for the pair
    Then it holds one line for each table with a steering column
    And it holds no key of any row

  @criterion-01a233fe-637c-7b60-bdcd-db4778b609d1 @module-sync
  Scenario: a lost cursor costs a full read and nothing else
    Given two places synced on the 2jz-gte engine, with a steering column named
    And rows are then edited in the source and what smugglr keeps for the pair is removed
    When the agent runs smugglr sync on them
    Then both places hold the same rows

  @criterion-01a233fe-637d-783b-a61a-da652e2b5678 @module-sync
  Scenario: a row marked deleted in a column of its own is carried as an edit
    Given two places synced on the 2jz-gte engine, with steering naming updated_at and deleted_at
    And a row's deleted_at is set in the source and its updated_at left alone
    When the agent runs smugglr sync on them
    Then the target's copy of that row carries the same deleted_at

  @criterion-01a233fe-637e-7a3b-893d-067ff14a2831 @module-sync
  Scenario: a row removed with DELETE is not carried unless hunting is on
    Given two places synced on the 2jz-gte engine, with a steering column named
    And a row is removed from the source with DELETE
    When the agent runs smugglr sync on them
    Then the target still holds that row

  @criterion-01a233fe-637f-74cc-9217-6a40fca7a1ad @module-sync
  Scenario: a hunt under stop names the missing rows and removes nothing
    Given two places synced on the 2jz-gte engine, with a steering column named and hunt_deletes on
    And a row is removed from the source with DELETE
    When the agent runs smugglr sync on them
    Then the record names that row's table as stopped
    And the target still holds that row

  @criterion-01a233fe-6380-7d05-b2ec-b19610dac763 @module-sync
  Scenario: a hunt under source makes the target match the source
    Given two places synced on the 2jz-gte engine, with a steering column named and hunt_deletes on
    And one row is removed from the source with DELETE and another from the target
    When the agent runs smugglr sync on them with --sync-mode source
    Then the first row is gone from the target
    And the target holds the second row again
    And both places hold the same rows

  @criterion-01a233fe-6381-79ee-b1cd-1b7debb14186 @module-sync
  Scenario: a hunt reads no key when the counts agree
    Given two places synced on the 2jz-gte engine, with a steering column named and hunt_deletes on
    When the agent runs smugglr sync on them and nothing has changed
    Then neither place was asked for the keys of any table

  @criterion-01a233fe-6382-7347-9172-0ada3e3f70f3 @module-sync
  Scenario: a row written since the run began is never removed by a hunt
    Given two places synced on the 2jz-gte engine, with a steering column named and hunt_deletes on
    And a row is added to the source after the run has read it
    When the run goes on to hunt with --sync-mode target
    Then the source still holds that row

  @criterion-01a233fe-6383-7ff4-a996-90287f86e7d0 @module-sync
  Scenario: a local file and an HTTP-SQL service sync as two files do
    Given a local file and an HTTP-SQL service synced on the 2jz-gte engine, with a steering column named
    And rows are then added and edited in the file and in the service
    When the agent runs smugglr sync on them
    Then both places hold the same rows
    And the record is the one two local files holding those rows give

  @criterion-01a233fe-6384-7952-8644-7a775c91024a @module-sync
  Scenario: the engine setting names one of two engines
    Given a config whose engine setting is ls3
    When the agent runs smugglr sync on two places
    Then smugglr exits 2 before reading either place
    And the error names 2jz-gte and b48
