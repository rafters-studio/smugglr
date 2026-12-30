# Generated from the legion requirement. Do not hand-edit this file.
Feature: a shop on a laptop and one somewhere else are kept in step

  @criterion-01a14bed-4909-7023-8f5a-6aed63e21762
  @criterion-01a14bed-4d5a-7dc2-b311-ed9c254c9fdc
  @criterion-01a14bed-4d5a-7dc2-b311-edbc7bdb0839
  @criterion-01a14bed-5c0f-7821-a114-90c6a6aae56e
  @criterion-01a14bed-5c0f-7821-a114-90ec404c9b7c
  @criterion-01a14bed-5c0f-7821-a114-91242c0b62c7
  @criterion-01a14bed-5c0f-7821-a114-9139a64f2f05
  @criterion-01a14bed-5c0f-7821-a114-9159a7083943
  @criterion-01a14bed-6ee4-73d2-a7eb-4ede6c89fd8d
  @criterion-01a14bed-6ee4-73d2-a7eb-4ee6dafa5a8a
  @criterion-01a14bed-6ee4-73d2-a7eb-4ef2a287d783
  @criterion-01a14bed-6ee4-73d2-a7eb-4f0ac39253ff
  @criterion-01a14bed-6ee4-73d2-a7eb-4f185635fec9
  @criterion-01a14bed-6ee4-73d2-a7eb-4f2e5961b908
  @criterion-01a14bed-6ee4-73d2-a7eb-4f3ebbf94efc
  @criterion-01a14bed-6ee4-73d2-a7eb-4f481043b8fe
  @criterion-01a14bed-6ee4-73d2-a7eb-4f6eb5a59be0
  @criterion-01a14bed-7cc2-7a31-be37-607bc718af88
  @criterion-01a14bed-7cc2-7a31-be37-60931d9b1352
  @criterion-01a14bed-7cc2-7a31-be37-60a4293b3636
  @criterion-01a14bed-813e-7e03-9baf-886e8e7289a6
  @criterion-01a14bed-813e-7e03-9baf-8878d4c740c7
  @criterion-01a14bed-813e-7e03-9baf-888807681a4e
  @criterion-01a14bed-813e-7e03-9baf-88b66831671e
  @criterion-01a14bf0-b502-7a61-8c7b-f6b08b150ecb
  @criterion-01a14c16-4bdd-7001-b4c6-73e037b2bdfe
  @criterion-01a14c16-58bf-7c91-b685-dfe1407e0836
  @criterion-01a14c16-75a2-7872-bdde-c1c59e3b8d67
  @criterion-01a15879-7109-72e0-ad34-19e0cdd7b4bf
  @hosted @module-front-ends @module-memory @module-places @module-smugglr-core
  Scenario Outline: a week of selling
    Given a shop on a laptop, and an empty one with its tables in <place>
    When she syncs
    Then both have the whole shop
    When on the laptop she adds an album and edits an artist, and there one album is added, one deleted and an order edited
    And she syncs
    Then both have all five
    When both sides change one price, and each deletes an order the other edits
    And she syncs
    Then it stops and names the album and both orders, says how to choose, and each side keeps its own
    When she adds an artist on the laptop before she has chosen
    And she syncs
    Then both have the artist, and the album and the orders still wait
    When she syncs and says the laptop's copy stays
    Then both have the laptop's price and orders, and it names what it replaced there
    When both sides change another price, she deletes an order edited there, and there an album she edits is deleted
    And she syncs and says the other copy stays
    Then both have what the other side had, and it names what it replaced on the laptop
    When she deletes an artist on the laptop
    And she syncs
    Then the artist and their albums are gone from both, and nothing else is
    When she syncs
    Then it says in step, and there is nothing of smugglr's in either shop

    Examples:
      | place               |
      | a file              |
      | an HTTP-SQL service |
      | Cloudflare D1       |
