# Generated from the legion requirement. Do not hand-edit this file.
Feature: odd values and huge ones cross whole, or are named

  @criterion-01a14be5-057d-7163-9138-9064dbf7fa68
  @criterion-01a14bed-60a6-78b2-99ee-8f0c7ca5bc64
  @criterion-01a14bed-60a6-78b2-99ee-8f1fa96b7d2a
  @criterion-01a179b5-c8dd-7110-af7d-dd0fec9fde43
  @criterion-01a2c3b3-ade7-7740-ae6a-1e6e9131479d
  @criterion-01a2c3b3-ade7-7740-ae6a-1e78a241f423
  @module-places @module-smugglr-core @module-sync
  Scenario Outline: odd values and huge ones
    Given a laptop with values and keys of every kind, <place> with 3,000 notes, and smugglr on <engine>
    When she syncs them
    Then each has every value the other has, kind for kind, and every note
    And on s50 the record says once that the database hands out the keys of one table
    When a value that is nothing, one that is empty text and one that is no bytes each become the next
    And she syncs them
    Then each has every value the other has, kind for kind, and every note
    When she adds a photo too large to carry beside a small one, and asks for a dry run
    Then it names the photo, its size, the limit and whose it is, and nothing has moved
    When she syncs them
    Then the small one is there, and the photo is named and is not
    When something there writes names in capitals, and she adds a name
    And she syncs them
    Then smugglr exits 4 and names the row that did not read back as written

    Examples:
      | place                            | engine  |
      | a service of small answers       | s50     |
      | a service asked for small ones   | 2jz-gte |
      | Cloudflare D1                    | s50     |
      | Cloudflare D1                    | 2jz-gte |
