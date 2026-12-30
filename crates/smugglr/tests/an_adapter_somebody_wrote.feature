# Generated from the legion requirement. Do not hand-edit this file.
Feature: somebody writes an adapter for a service smugglr does not know

  @criterion-01a14bed-7cc2-7a31-be37-6083dd3bd3e7
  @module-places
  Scenario: their program keeps a file in step with it
    Given a file of notes, and a service with another note, reached through an adapter with only the functions it must have
    When their program syncs the two
    Then both have all the notes, and the record weighs them
    When a note is edited and one deleted on the service, and one is added to the file
    And their program syncs the two
    Then both have the same notes, and the record names the one deleted
    When both edit one note
    And their program syncs the two
    Then the record stops on that note, and nothing has changed
    When their program syncs the two, and says the file's copy stays
    Then both have the same notes, and the record names the one replaced
    When two notes are added to the file, and the service fails as it takes them
    And their program syncs the two
    Then the program gets the adapter's own words, and nothing has changed
    When the service answers again
    And their program syncs the two
    Then both have the same notes
    When a note is added to the file, and their program picks the engine that asks statements
    Then the program is told the adapter cannot be asked one, and nothing has changed
