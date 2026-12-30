# Generated from the legion requirement. Do not hand-edit this file.
Feature: a migration is carried to a hosted database

  @criterion-01a1aa82-c6bb-7679-a8c0-d0ed5f1ef945
  @criterion-01a1aa82-c6be-76a0-9488-024ff6210b16
  @criterion-01a1aa82-c6c4-736d-871d-0c1269d9807a
  @criterion-01a1aa82-c6ca-705f-8471-9501528f65b8
  @criterion-01a1aa82-c6d3-75d9-9c48-04cb0fae386f
  @criterion-01a1aa82-c6d6-7ac9-be17-812d7ca8ce1a
  @criterion-01a1aa82-c6e2-746a-860d-7c05e914452f
  @criterion-01a1aa82-c6e5-7aea-a3ad-8b1279658ae8
  @criterion-01a1aa82-c6e8-70db-9052-bc4e6ac761b2
  @criterion-01a1ad0f-dcea-74cb-9ee8-150de399372f
  @criterion-01a1ad0f-dcef-7100-a927-6a214f1da6fa
  @module-smugglr
  Scenario Outline: she tries it on the laptop, checks it, and carries it
    Given a shop on a laptop that ran its migrations, and <place> that nobody migrated
    When she carries
    Then the place has the shop and the laptop's ledger, and lost nothing of its own
    When something is sold on the laptop, a price changes there, and she writes two migrations
    And she asks what it would do
    Then it shows what the laptop would run, and nothing has changed
    When she carries
    Then the laptop has run them for her to check, the place has not, and a snapshot is from before
    When she edits an album and a credit while she checks, and there a visitor is counted
    And she asks what it would do
    Then it shows what the place would run, and nothing has changed
    When she carries
    Then the place has run them, her edit crossed, and the snapshot is gone
    When she syncs
    Then it is in step, with nothing to move
    When she writes a migration that rebuilds a table and leaves its columns as they were
    And she carries
    And she carries
    Then the table is rebuilt there, and both sides hold every row
    When she writes a migration that takes a column from a table others reference
    And she carries
    And she edits an album and a credit while she checks, and there a visitor is counted
    And she asks what it would do
    Then it shows each table it would drop, children first, and nothing has changed
    When another table there has taken the name of an index
    And she carries
    Then it says the name is taken, and no table there was dropped
    When the name is free again
    And she carries
    Then the column is gone from both, and both sides hold every row and every child

    Examples:
      | place                      |
      | an empty D1 database       |
      | a D1 database made by hand |
      | a file made by hand        |

  @criterion-01a1b3a8-87b2-7f13-9deb-9e46373e30d0
  @criterion-01a1b3a8-87b2-7f13-9deb-9e87841054a9
  @criterion-01a1b3a8-87b2-7f13-9deb-9e921fa94d41
  @criterion-01a1b8b3-911f-7873-b069-969235e698fa
  @criterion-01a1b8b3-911f-7873-b069-96a19f850e4c
  @criterion-01a1b8b3-911f-7873-b069-96b94ad76f7b
  @module-smugglr
  Scenario Outline: migratr carries it itself, through smugglr exec
    Given a stockroom on a laptop, and the same in <place>, its ledger from before the hashes
    When migratr reads the place through smugglr exec
    Then it gets the schema, the ledger and the laptop's fingerprint, and none of its rows
    When migratr runs a migration on the laptop, and then its statements there
    Then the place has the laptop's shape, ledger row and fingerprint, and its own rows
    When migratr takes the migration down on the laptop, and then there
    Then the place is as it was before the migration
    And smugglr's help does not name exec

    Examples:
      | place         |
      | Cloudflare D1 |
      | a file        |
