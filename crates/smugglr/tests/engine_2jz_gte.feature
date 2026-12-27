# Generated from the legion requirement. Do not hand-edit this file.
# FR-SMUGGLR-087 rev 6 holds the 2jz-gte engine's scenarios; the one left out, the default engine, is #696.
Feature: the 2jz-gte engine compares the two places and keeps one cursor per table, last_sync in the config, beside b48 (FR-SMUGGLR-087)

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
  Scenario: nothing is kept between runs but a last_sync for each table, in the config
    Given two places synced on the 2jz-gte engine, with a steering column named
    When the agent looks at what smugglr keeps for the pair
    Then the config holds one last_sync for each table with a steering column, under the two places
    And smugglr keeps no other file for the pair
    And nothing it keeps holds the key of any row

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
  Scenario: a row removed with DELETE is not carried
    Given two places synced on the 2jz-gte engine, with a steering column named
    And a row is removed from the source with DELETE
    When the agent runs smugglr sync on them
    Then the target still holds that row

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

  @criterion-01a2a545-3a2f-721f-bf6f-775e7eb6d1c7 @module-sync
  Scenario: a row added with no steering value is carried
    Given two places synced on the 2jz-gte engine, with a steering column named
    And a row with no steering value is then added in the source
    When the agent runs smugglr sync on them
    Then both places hold the same rows

  @criterion-01a2a545-3a31-7680-b443-69eab301765e @module-sync
  Scenario: an edit that clears the steering value is never passed over or overwritten
    Given two places synced on the 2jz-gte engine, with a steering column named
    And a row is then edited in the source and its steering value cleared
    When the agent runs smugglr sync on them
    Then the record names that row as stopped
    And each place holds its own copy of that row

  @criterion-01a2a545-3a34-7768-8a68-bd1a55dd85a5 @module-sync
  Scenario: the record says why a table was read whole
    Given two places synced on the 2jz-gte engine, with a steering column named
    And a row with no steering value is then added in the source
    When the agent runs smugglr sync on them
    Then the record says that table was read whole because a row has no steering value
    And the config holds no last_sync for that table

  @criterion-01a2a545-3a36-74b7-819d-a3f1b1afc14a @module-sync
  Scenario: last_sync set back has rows read again
    Given two places synced on the 2jz-gte engine, with a steering column named
    And a row stamped behind last_sync is then added in the source
    And that table's last_sync is set back to before that row
    When the agent runs smugglr sync on them
    Then both places hold the same rows

  @criterion-01a2a545-3a39-78d6-8740-560d8ffcff50 @module-sync
  Scenario: the rest of the config is left as it was
    Given a config holding settings and comments the person wrote
    When the agent runs smugglr sync on two places on the 2jz-gte engine, with a steering column named
    Then every line the person wrote is in the config unchanged

  @criterion-01a2b8d7-48fc-7366-a435-3395ec130f31 @module-sync
  Scenario: a last_sync that is not a timestamp costs a full read
    Given two places synced on the 2jz-gte engine, with a steering column named
    And rows are then edited in the source and that table's last_sync is set to text that is not a timestamp
    When the agent runs smugglr sync on them
    Then both places hold the same rows

  @criterion-01a2b8d7-48fe-7b7d-85ad-bf86e0646839 @module-sync
  Scenario: a row stamped in the future hides no other row
    Given two places synced on the 2jz-gte engine, with a steering column named
    And a row stamped later than now is then added in the source and synced
    And a row stamped now is then added in the target
    When the agent runs smugglr sync on them
    Then both places hold the same rows
    And the config holds no last_sync later than now
