# Generated from the legion requirement. Do not hand-edit this file.
Feature: of two copies of a row, the one with the newest date is kept

  @criterion-01a233fe-6375-7f49-a53b-2654cae5ffa4
  @criterion-01a233fe-6376-725b-8f82-fd1f1104e4cc
  @criterion-01a233fe-6377-7995-8341-9666dfe65b95
  @criterion-01a233fe-6379-7702-a3f5-f7f35edc4e88
  @criterion-01a233fe-637a-76c8-9015-19d6935d4d1d
  @criterion-01a233fe-637b-7bee-bfad-bb15ded6ab36
  @criterion-01a233fe-637c-7b60-bdcd-db4778b609d1
  @criterion-01a233fe-637d-783b-a61a-da652e2b5678
  @criterion-01a233fe-637e-7a3b-893d-067ff14a2831
  @criterion-01a233fe-6383-7ff4-a996-90287f86e7d0
  @criterion-01a233fe-6384-7952-8644-7a775c91024a
  @criterion-01a2a545-3a2f-721f-bf6f-775e7eb6d1c7
  @criterion-01a2a545-3a31-7680-b443-69eab301765e
  @criterion-01a2a545-3a34-7768-8a68-bd1a55dd85a5
  @criterion-01a2a545-3a36-74b7-819d-a3f1b1afc14a
  @criterion-01a2a545-3a39-78d6-8740-560d8ffcff50
  @criterion-01a2b8d7-48fc-7366-a435-3395ec130f31
  @criterion-01a2b8d7-48fe-7b7d-85ad-bf86e0646839
  @criterion-01a2b8ff-9d07-7d54-97ec-38f0e7d50499
  @criterion-01a2b8ff-9d09-7683-b98c-9d9a2236bc95
  @criterion-01a2b8ff-9d0c-71fe-ad04-3bd16361a5b6
  @criterion-01a2b8ff-9d0e-7fb2-a131-598d2939f602
  @criterion-01a2b8ff-9d11-7b2f-8f4a-49b6f79b5db2
  @criterion-01a2b8ff-9d13-75b9-9f5f-bfa66628845f
  @criterion-01a2b8ff-9d16-7f4a-bac0-17bd10387f14
  @criterion-01a2b8ff-9d18-742b-90b7-594b9d796d52
  @criterion-01a2b8ff-9d1b-760f-8a9c-431fe576bf75
  @criterion-01a2b8ff-9d1e-7c1e-b142-755a8a6f27bd
  @module-core @module-sync
  Scenario Outline: the newest date wins
    Given a shop whose rows have dates, an empty one in <place>, and a config she wrote herself
    When she syncs by date
    Then both have every row, and all that is kept is one last_sync a table, in UTC, below what she wrote
    When orders are added with a date in every style, and in the other shop one is edited and one added
    And she syncs by date
    Then both have every order, each date as it was written
    When each row is edited in both shops, the dates in two styles, a UUIDv7, a version and days first
    And she syncs by date
    Then both have the later copy of each
    When an order is added with no date
    And she syncs by date
    Then both have it, and the record says why the orders were read whole, and keeps no last_sync of them
    When edits clear the dates of an order and a tool, and a product with none is changed in both
    And she asks what a sync by date would do
    Then it names all three, and her config is as it was
    When she syncs by date
    Then it stops and names all three, writes no row, and keeps no last_sync of the tools
    When she syncs by date, and the first shop's copies stay
    Then both have the first shop's rows
    When every row has its date again, and is in step
    And one is deleted, one in stock is marked removed, and one is added with a date long past
    And she syncs by date
    Then the mark crosses, and neither the delete nor the order from the past does
    When she sets last_sync back by hand to before that order
    And she syncs by date
    Then both have that order
    When rows with old dates are edited, and one last_sync is no date and another is gone
    And she syncs by date
    Then both have the edits
    When an order is dated tomorrow and synced, and in the other shop one is added now
    And she syncs by date
    Then both have the one added now, and no last_sync is later than now
    When both shops date an order by days or months, nobody says which, and a member's key is their date
    And she syncs by date
    Then it stops, names both rows, and says which line to add to the config
    When the config names an engine there is not, or a format that is none
    Then smugglr says so before it looks at either shop

    Examples:
      | place               |
      | a file              |
      | an HTTP-SQL service |

  @criterion-01a14bed-72a8-7b31-abbd-3cb7fe3b8076
  @criterion-01a14bed-72a8-7b31-abbd-3ccd849d5c1e
  @criterion-01a14bed-72a8-7b31-abbd-3cd3faaf007e
  @criterion-01a14bed-72a8-7b31-abbd-3ce1b2645982
  @criterion-01a14bed-72a8-7b31-abbd-3cf53995f701
  @criterion-01a14bed-72a8-7b31-abbd-3d0d1302b90c
  @criterion-01a14bed-75a7-7210-9d31-04aaa4d813f4
  @module-front-ends @module-smugglr-core
  Scenario: the newest date wins on s50, when she asks for it
    Given two shops on s50, with rows changed in both, and tables with no date to go by
    When she syncs with --sync-mode last
    Then it names every table without a date, and nothing is read, written or kept
    When she names a date for those, and syncs with --sync-mode last
    Then the later copy is kept, one with the same date stops, and so do keys the database hands out
    When both shops date an order by days or months, and she syncs with --sync-mode last
    Then the order stops, and the record says which line to add
    When she adds that line, and syncs with --sync-mode last
    Then the later day is kept
