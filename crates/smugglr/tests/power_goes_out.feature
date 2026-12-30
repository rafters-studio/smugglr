# Generated from the legion requirement. Do not hand-edit this file.
Feature: the power goes out halfway through a sync, and nothing is lost

  @criterion-01a14bed-4d5a-7dc2-b311-edcac086a5bd
  @criterion-01a14bed-4d5a-7dc2-b311-edda0371ac87
  @criterion-01a14bed-5c0f-7821-a114-9144e7a109e5
  @criterion-01a14bed-8499-7e32-9e9a-8361d15d3e83
  @criterion-01a14bed-8499-7e32-9e9a-83759a7c5dd5
  @criterion-01a14bed-8499-7e32-9e9a-838d0ee4a387
  @criterion-01a14bed-8499-7e32-9e9a-839f719641bc
  @module-front-ends @module-memory @module-smugglr-core
  Scenario: the power goes out halfway
    Given a shop on a laptop, and a server with its tables and an artist of its own
    When she syncs for the first time, and the power goes out halfway
    Then each has the other's artists, and nothing that came after them
    When she asks what a sync would do
    Then it says the rest would move, and nothing has
    When each deletes the artist only it had before, and she syncs once the power is back
    Then both have the whole shop, without those two
    When she adds an artist, an album and an order and edits another, and the power goes out halfway through her sync
    Then the server has the artist, and nothing that came after it
    When the order is edited on the server too, she deletes the artist, and she syncs once the power is back
    Then the artist is gone from both, the album is on both, and it stops and names the order
    When she syncs, and the laptop's copies stay
    Then both have the laptop's shop, and nothing of the runs is left
    When she adds an artist and an order, and the power goes out before the server says it has the artist
    Then the server has the artist, and nothing that came after it
    When she syncs only the albums, then deletes the artist and syncs the rest
    Then the artist is gone from both, and the order is on both
    When she adds an artist and an album, and the server drops the connection halfway
    Then smugglr exits 4 and names the artist it wrote
    When she syncs while the server does not answer
    Then smugglr exits 3, and the server has what it had
    When the server answers again, and she syncs
    Then both have the laptop's shop, and nothing of the runs is left
    When an artist is added on the server, and the power goes out as smugglr writes to the laptop
    Then the laptop has nothing of it
    When the server answers again, and she syncs
    Then the artist is on both
    When she deletes the artist, and the power goes out before the server does
    Then the server has the artist still
    When the server answers again, and she syncs
    Then both have the laptop's shop, and nothing of the runs is left
