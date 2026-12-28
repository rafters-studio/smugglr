# Generated from the legion requirement. Do not hand-edit this file.
# FR-SMUGGLR-088 rev 2.
Feature: dates in a steering column are read by one reader and compared as moments in time (FR-SMUGGLR-088)

  @criterion-01a2b8ff-9d07-7d54-97ec-38f0e7d50499 @module-core
  Scenario: the later moment is kept, however it is written
    Given two places where a row was edited at 08:00 as JavaScript writes it and at 15:00 as SQLite writes it
    When the agent runs smugglr sync on them with each engine and --sync-mode last
    Then both places hold the 15:00 copy of that row each time

  @criterion-01a2b8ff-9d09-7683-b98c-9d9a2236bc95 @module-core
  Scenario: a later row in another style is not passed over
    Given two places synced on the 2jz-gte engine, with a steering column named
    And rows stamped later than last_sync are then added in the source, one in each style read with nothing set
    When the agent runs smugglr sync on them
    Then both places hold the same rows

  @criterion-01a2b8ff-9d0c-71fe-ad04-3bd16361a5b6 @module-core
  Scenario: a format says which is the day
    Given a config whose format for a table's steering column is %d/%m/%Y
    And two places where one row differs, stamped 03/04/2026 in the source and 20/03/2026 in the target
    When the agent runs smugglr sync on them with --sync-mode last
    Then both places hold the source's copy of that row

  @criterion-01a2b8ff-9d0e-7fb2-a131-598d2939f602 @module-core
  Scenario: text smugglr cannot read is never guessed
    Given two places where one row differs, stamped 03/04/2026 and 04/03/2026, with no format set
    When the agent runs smugglr sync on them with --sync-mode last
    Then the record names that row as stopped
    And the record names the column and the format line to add
    And each place holds its own copy of that row

  @criterion-01a2b8ff-9d11-7b2f-8f4a-49b6f79b5db2 @module-core
  Scenario: a format that is not valid is refused
    Given a config whose format for a steering column is not valid
    When the agent runs smugglr sync on two places
    Then smugglr exits 2 before reading either place
    And the error names the format

  @criterion-01a2b8ff-9d13-75b9-9f5f-bfa66628845f @module-core
  Scenario: last_sync is in UTC
    Given two places on the 2jz-gte engine whose newest row is stamped with a time zone other than UTC
    When the agent runs smugglr sync on them
    Then the config's last_sync for that table is that moment in UTC

  @criterion-01a2b8ff-9d16-7f4a-bac0-17bd10387f14 @module-core
  Scenario: a UUIDv7 is read as a timestamp
    Given two places where one row differs, each copy with a UUIDv7 in its steering column
    When the agent runs smugglr sync on them with --sync-mode last
    Then both places hold the copy whose UUIDv7 is later

  @criterion-01a2b8ff-9d18-742b-90b7-594b9d796d52 @module-core
  Scenario: a key is never the cursor
    Given two places synced on the 2jz-gte engine, with the UUIDv7 primary key named as the steering column
    And a row is then edited in the source
    When the agent runs smugglr sync on them
    Then the record names that row as stopped
    And the config holds no last_sync for that table

  @criterion-01a2b8ff-9d1b-760f-8a9c-431fe576bf75 @module-core
  Scenario: a version number orders as a number
    Given two places where one row differs, with version 10 in the source and 9 in the target
    When the agent runs smugglr sync on them with --sync-mode last
    Then both places hold the source's copy of that row

  @criterion-01a2b8ff-9d1e-7c1e-b142-755a8a6f27bd @module-core
  Scenario: a date is never rewritten
    Given two places synced on the 2jz-gte engine, with a format set for the steering column
    And a row is then added in the source
    When the agent runs smugglr sync on them
    Then the target's copy of that row has the same steering text
