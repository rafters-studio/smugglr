# Generated from the legion requirement. Do not hand-edit this file.
Feature: a shop's first day with a server

  @criterion-01a14bed-657d-7353-b2bb-44f3b5dfb317
  @criterion-01a14bed-657d-7353-b2bb-4513d83aa4d5
  @criterion-01a14bed-657d-7353-b2bb-4529a881ff60
  @criterion-01a14bed-657d-7353-b2bb-45335407d68c
  @criterion-01a14bed-6a79-7543-91fc-fff36b96d242
  @criterion-01a14bed-6a79-7543-91fd-000d94ff70bb
  @criterion-01a14bed-6a79-7543-91fd-0017554b5917
  @criterion-01a14bed-6a79-7543-91fd-003421b1475b
  @criterion-01a14bed-7869-73b3-8435-7af9ecc26051
  @criterion-01a14bed-7869-73b3-8435-7b06141f1ccd
  @criterion-01a14bed-7869-73b3-8435-7b1576b79fa4
  @criterion-01a14bed-7869-73b3-8435-7b37c5bef6f4
  @criterion-01a14bed-7869-73b3-8435-7b4a4a1940ba
  @criterion-01a14bed-7869-73b3-8435-7b5a619a66c7
  @criterion-01a14bed-813e-7e03-9baf-88c699476f1b
  @criterion-01a14c16-5feb-74e2-b96d-6f2f229c4554
  @criterion-01a162d4-3aff-71a3-84cf-2d93036ee1ed
  @criterion-01a162d4-3aff-71a3-84cf-2dbcf9a224b4
  @criterion-01a1ad87-20ee-7706-b0f4-9be8e12416d8
  @criterion-01a1b3a8-880c-7682-8bd1-4cdb859dbf81
  @criterion-01a1b3a8-880c-7682-8bd1-4ce9696c0766
  @criterion-01a1b3a8-880c-7682-8bd1-4cfc9c1dc1bb
  @criterion-01a1b3a8-880c-7682-8bd1-4d01a79b0520
  @criterion-01a1b3a8-880c-7682-8bd1-4d2f7cc4ca5f
  @module-memory @module-places @module-smugglr @module-smugglr-core
  Scenario: the first day
    Given a shop on a laptop, and a new server with nothing on it
    When she syncs the shop
    Then it says the server has no tables, and makes none
    When she makes all of its tables there but one
    And she syncs the shop
    Then it names the table the server lacks, and nothing has moved
    When she makes that one, and one the laptop has not
    And she syncs the shop
    Then it names the table the laptop lacks, and nothing has moved
    When she drops it, and has one with its columns in another order, one of another type and one too many
    And she syncs the shop
    Then it names each column that differs, and nothing has moved
    When she asks what a sync would meet
    Then it says first what is in the way, then what each place is, and nothing has moved
    When she makes them alike, with some rows there already, and asks again
    Then it says nothing is in the way
    When she syncs the shop
    Then it is too much, it says how to move it instead, and nothing has moved
    When she leaves her photos out, and asks for a dry run
    Then it says what would move and its weight, and nothing has moved
    When she syncs the shop
    Then each has the other's rows, a price that differs stops, and what is ignored is as it was
    When she deletes an album both had from the start, and says the laptop's copies stay
    Then the album is gone from the server and has the laptop's price
    When she syncs the shop with a second database, at Cloudflare
    Then that is a first sync of its own, and the server is still in step
