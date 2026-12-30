# Generated from the legion requirement. Do not hand-edit this file.
Feature: that migration goes wrong, and no row is lost

  @criterion-01a1aa82-c6c1-7e6d-9040-51bfe720a1f5
  @criterion-01a1aa82-c6c7-7d64-8a22-0b348417d281
  @criterion-01a1aa82-c6cd-7adb-8ebe-0b0172f19f43
  @criterion-01a1aa82-c6d9-7838-8db8-f38159a9c034
  @criterion-01a1aa82-c6dc-709e-997b-442a0670b601
  @criterion-01a1aa82-c6df-764f-9246-2b6852532b1d
  @criterion-01a1aa9d-989f-7109-a1a2-4dbad1f69b00
  @criterion-01a1ad0f-dcec-7a36-b78a-6092775a138a
  @module-smugglr
  Scenario Outline: each time it stops, says why, and she puts it right
    Given a shop on a laptop that ran its migrations, and <place> with no rows and a column of its own
    When she carries
    Then it stops and names the column, and nothing has changed
    When she drops the column there, writes a migration, and allows 10 bytes for a first sync
    And she carries
    Then it is too much for one sync, and nothing has changed
    When she lifts the limit
    And she carries
    And she carries
    Then the place has the shop, and has run the migration
    When both change a price, an artist goes from the laptop, and she writes a migration
    And she carries
    Then it stops and names the price, and nothing has changed
    When she syncs and says the laptop's copy stays
    And she carries
    And a price changes there while she checks
    And she carries
    Then it stops and names the row, and nothing has changed
    When she changes the same price, and turns safe off
    And she carries, reading the record as JSON
    Then the place has run it, each side keeps its price, and the snapshot is the way back
    When she carries and says the laptop's copy stays
    Then both hold the laptop's shop, and the snapshot is gone
    When both change a price again
    And she asks what it would do
    Then it says it would stop, and nothing has changed
    When she syncs and says the laptop's copy stays
    And she writes a migration that rebuilds a table and its children
    And she carries
    And she carries
    Then the tables were rebuilt with no snapshot, and both hold the laptop's shop
    When she writes a migration that fails there, on a row the laptop does not hold
    And she carries
    And she carries
    Then it says what failed, and the place is as it was
    When she removes the row there
    And she carries
    Then both hold the laptop's shop
    When she turns safe on, and migratr runs a migration on the laptop itself
    And she carries
    Then it stops for want of a snapshot, and nothing has changed
    When migratr takes it down again
    And she carries
    And she carries
    Then both hold the laptop's shop
    When migratr runs another on the laptop itself, and she writes one more
    And she carries
    And she carries
    Then it stops, for the snapshot is from after the first, and nothing has changed
    When she carries once with safe off
    Then both hold the laptop's shop
    When she writes a migration that rebuilds a table and leaves its columns as they were
    And she carries
    And its file is changed once the laptop has run it
    And she carries
    Then it stops and names the file it lacks, and nothing has changed
    When the file is as it was, and a price changes there while she checks
    And she carries
    Then it stops and names the row, and nothing has changed
    When that price is as it was, and an album is added there
    And she carries
    Then it stops and names the album added, and nothing has changed
    When that album goes again, and another is deleted there
    And she carries
    Then it stops and names the album deleted, and nothing has changed
    When somebody runs a migration there that the laptop has not
    And she carries
    Then it stops and names the version, and nothing has changed
    When what ran there has the version of one of hers, and other contents
    And she carries
    Then it stops and names that version, and nothing has changed

    Examples:
      | place         |
      | Cloudflare D1 |
      | a file        |

  @module-smugglr
  Scenario Outline: a migration that empties a table it does not name is stopped before it is carried
    Given a shop whose albums have tracks, on a laptop that keeps <journal>, and in <place>, in step
    When her run of a migration is killed in the middle, she writes another in its place, and edits a credit
    And she asks what it would do
    Then it says none had run and what the laptop would run, and nothing has changed
    When she takes the edit back, and the laptop has run it, with nothing checked
    And she carries
    Then it checks that one, and stops for her to check it too
    When she carries
    Then both sides hold every track
    When she writes a migration that fails on the laptop
    And she carries
    Then it says what failed, nothing has changed, and she can still sync
    When she writes one that drops the albums in its place, between two that name the tracks
    And she carries
    Then it stops at that one and names both tables that lost rows, the place is as it was, and the snapshot is the way back
    When she carries
    Then it stops for the rows that are not back, and nothing has changed
    When she edits a credit
    And she carries
    Then it stops until the snapshot is put back, says how and what goes with it, and nothing has changed
    When she asks what it would do
    Then it stops until the snapshot is put back, says how and what goes with it, and nothing has changed
    When she syncs, either way round, asks what a sync would do, and stashes the laptop
    Then each stops until the snapshot is put back and says how, and nothing has changed
    When she turns safe off, and syncs
    Then it goes on, and stops on the two shapes
    When she turns safe on, and migratr takes down what has run
    And she carries
    Then it stops until the snapshot is put back, says how and what goes with it, and nothing has changed
    When her app is killed in the middle of an edit, and she does what it says
    And she writes a migration with raw SQL in place of that one
    And she carries
    Then it says that one could not be checked, and the laptop has run it with every track
    When that run had been killed just before its end, and she carries
    Then it goes on from there, and says again that one could not be checked
    When she carries
    Then both sides hold every track
    When a run of raw SQL that deletes the tracks is killed there, and migratr takes it down
    And she carries
    Then it stops for the tracks that are not back, and nothing has changed
    When she puts the snapshot back, and that migration away
    And she carries
    Then both sides hold every track
    When she turns safe off, and writes the migration again
    And she carries
    Then nothing is checked, and the laptop has run it
    When she carries
    Then the albums and the tracks are gone from both, as she meant

    Examples:
      | place         | journal            |
      | Cloudflare D1 | a -wal             |
      | a file        | a rollback journal |

  @criterion-01a1aa82-c6d3-75d9-9c48-04cb0fae386f @module-smugglr
  Scenario Outline: a rebuild that would lose rows is refused before anything is dropped
    Given a parent table on a laptop and there, in step, and a rebuild of it with <trouble>
    When she carries
    And she carries
    Then it stops and says <why>, and nothing there was dropped

    Examples:
      | trouble                              | why                                                                                       |
      | raw SQL in the same migration        | Migration 20270101000000_rebuild holds raw SQL                                            |
      | raw SQL in a later one               | Migration 20270201000000_later holds raw SQL                                              |
      | a table that references itself       | A rebuild would drop parent, and its rows might not come back                             |
      | two tables that reference each other | A rebuild would drop child, and its rows might not come back                              |
      | an ignored table that references it  | A rebuild would drop kept_away, which the config's ignore list keeps smugglr from reading |

  @criterion-01a1b3a8-87b2-7f13-9deb-9e5128bc05a9
  @criterion-01a1b3a8-87b2-7f13-9deb-9e6e963fa706
  @criterion-01a1b3a8-87b2-7f13-9deb-9e7e452f2b3a
  @criterion-01a1b3a8-87b2-7f13-9deb-9e87841054a9
  @criterion-01a1b8b3-911f-7873-b069-969235e698fa
  @criterion-01a1b8b3-911f-7873-b069-96b94ad76f7b
  @module-smugglr
  Scenario Outline: smugglr exec runs only what the laptop ran, on the shape it expects
    Given a stockroom on a laptop, and the same in <place>, its ledger from before the hashes
    And migratr has run a migration on the laptop
    When migratr sends other statements, or another version
    Then exec refuses each with its reason, and the place is as it was
    When the laptop's ledger has no hash for it
    Then exec refuses it for that, and the place is as it was
    When a CHECK there is not the laptop's
    Then exec refuses it for the shape, and the place is as it was
    When two of the rows there cannot share the migration's unique index
    Then exec says what failed, and the place is as it was
    When migratr sends the way down too soon, or not as it was
    Then exec refuses each way down, and the place is as it was
    When migratr asks for a table's rows, or for nothing
    Then exec says how it is used, and prints no row

    Examples:
      | place         |
      | Cloudflare D1 |
      | a file        |
