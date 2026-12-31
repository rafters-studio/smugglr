# Generated from the legion requirement. Do not hand-edit this file.
Feature: a script keeps two shops in step, and reads what smugglr says

  @criterion-01a14be5-057d-7163-9138-90702b17b1dd
  @criterion-01a14bed-4909-7023-8f5a-6a8d0742c221
  @criterion-01a14bed-4909-7023-8f5a-6a9d4b4fc554
  @criterion-01a14bed-4909-7023-8f5a-6aa060849495
  @criterion-01a14bed-4909-7023-8f5a-6ab8f82913b4
  @criterion-01a14bed-4909-7023-8f5a-6acac6b87d0e
  @criterion-01a14bed-4909-7023-8f5a-6ad815d86866
  @criterion-01a14bed-5112-7002-b72f-4272b004411c
  @criterion-01a14bed-5112-7002-b72f-4283f84d3e2e
  @criterion-01a14bed-5112-7002-b72f-429ae7829fae
  @criterion-01a14bed-5c0f-7821-a114-9099223a3832
  @criterion-01a14bed-5c0f-7821-a114-90a656c50b9a
  @criterion-01a14bed-5c0f-7821-a114-90bde61d7310
  @criterion-01a14bed-5c0f-7821-a114-90d5ecfde439
  @criterion-01a14bed-5c0f-7821-a114-90f5e6a4c4ef
  @criterion-01a14bed-5c0f-7821-a114-9107d1d6de20
  @criterion-01a14bed-657d-7353-b2bb-44d67ce1d3ff
  @criterion-01a14bed-657d-7353-b2bb-44ec8f7addcc
  @criterion-01a14bed-657d-7353-b2bb-4507f28693ab
  @criterion-01a14bed-6a79-7543-91fd-005d8c496793
  @criterion-01a14bed-75a7-7210-9d31-049332940dd9
  @criterion-01a14bed-75a7-7210-9d31-04b1d70b0df4
  @criterion-01a14bed-7cc2-7a31-be37-60b3a9434e90
  @criterion-01a15b12-a0e0-7dd3-8347-571eaf2eeb32
  @criterion-01a162d4-3aff-71a3-84cf-2dacd71e9f50
  @criterion-01a1ad0f-dce5-76f6-ae88-71a8d81cf1ba
  @criterion-01a1b3a8-880c-7682-8bd1-4d139fa2e95e
  @module-front-ends @module-memory @module-smugglr @module-smugglr-core
  Scenario: a script runs smugglr and reads the record
    Given a script with a shop and one that has only visits, and a program with the same two
    When the script asks what the two shops are
    Then it reads what each holds, and that nothing is in the way
    When the script asks what a sync would do
    Then it reads a preview of each table, and nothing has moved
    When it syncs
    Then it reads what moved, and that visits stopped on a number both gave out, each keeping its own
    When the second shop gives its visitor another number, and it syncs
    Then it reads that the visits moved both ways, and that it could not see a delete
    When it syncs only the albums and the artists, and each shop has an order too
    Then it reads of those two and no other, and neither order has moved
    When both shops change one price and give one visit number to two people, and it syncs
    Then it reads that the orders moved, and which rows of the other two stopped it, and why
    When it syncs again
    Then it reads that it stopped, and nothing moved
    When an order is deleted, and it syncs and says the second shop's copies stay
    Then it reads the order deleted and the rows replaced, by key
    When a first sync is more than its config lets cross
    Then it reads that it is too much, and nothing has moved
    When it gives smugglr lines it cannot run
    Then each exits 2 and says why, with no record
    When the second shop cannot be reached
    Then smugglr exits 3 and says so, with no record, and the program gets an error
    When it leaves smugglr to watch every second, an album comes in, and for a while a table is in one shop only
    Then it reads one record a run, the album in one, and that it went on after the runs that stopped
