# Generated from the legion requirement. Do not hand-edit this file.
# FR-SMUGGLR-059 rev 9 holds the --watch scenarios.
Feature: smugglr sync on the command line

  @criterion-01a14bed-72a8-7b31-abbd-3ce1b2645982 @module-front-ends
  Scenario: last without a steering column is a usage error
    Given two places whose orders and line_items tables have no steering column named in the config
    When the agent runs smugglr sync on them with --sync-mode last
    Then smugglr exits 2

  @criterion-01a14bed-72a8-7b31-abbd-3cf53995f701 @module-front-ends
  Scenario: the error lists every table without one
    Given two places whose orders and line_items tables have no steering column named in the config
    When the agent runs smugglr sync on them with --sync-mode last
    Then one error names both orders and line_items

  @criterion-01a14bed-4d5a-7dc2-b311-edcac086a5bd @module-front-ends
  Scenario: wrote then stopped exits 4
    Given a target that drops its connection after the run has written some rows
    When the agent runs smugglr sync on the source and that target
    Then smugglr exits 4

  @criterion-01a14bed-6ee4-73d2-a7eb-4f5034e44a20 @module-front-ends
  Scenario: no word for a better copy in the help
    Given the smugglr CLI
    When the agent reads the help of smugglr sync, smugglr mesh, smugglr stash and smugglr retrieve
    Then none of it contains the word wins
