# Generated from the legion requirement. Do not hand-edit this file.
Feature: --dryrun, and the record of what moved, and the self-keyed stop (FR-SMUGGLR-063, FR-SMUGGLR-069)

  @criterion-01a14bed-75a7-7210-9d31-04aaa4d813f4 @module-smugglr-core
  Scenario: under last a self-keyed table stops and says why
    Given two places whose sessions table is keyed INTEGER PRIMARY KEY, and whose other tables name a steering column
    When the agent runs smugglr sync on them with --sync-mode last and --json
    Then the record gives sessions the status stopped with an empty rows list
    And the why for sessions says two places would hand out the same key and names a random, unique key such as UUIDv7
