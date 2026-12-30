# Generated from the legion requirement. Do not hand-edit this file.
Feature: smugglr mesh as a command: its front ends, its node's name and port, its key file, and a flood (FR-SMUGGLR-078)

  @criterion-01a14bed-95be-7e81-9e8e-2e7689ef819b @module-front-ends
  Scenario: smugglr mesh is smugglr sync --sync-type mesh
    Given one node started with smugglr mesh and another with smugglr sync --sync-type mesh, with the same key file
    When a row is written on the first node's database
    Then the second node holds that row

  @criterion-01a17503-1c41-7da1-bfbe-c356defeddf0 @module-mesh
  Scenario: a node is named by its machine
    Given a node running smugglr mesh on a machine named laptop
    When a row is written on laptop's database
    Then the change the other nodes receive names laptop as its node

  @criterion-01a175e5-f67e-7e00-87b3-8096ec5c0eda @module-mesh
  Scenario: a key file others can read is refused
    Given a key file readable by its group
    When a node starts smugglr mesh with it
    Then the node does not start
    And it says chmod 600 on that key file fixes it

  @criterion-01a175e5-f67e-7e00-87b3-80a0a207fff3 @module-mesh
  Scenario: keygen makes a key, and appending one rotates it
    Given a key file written by smugglr mesh keygen and shared by two nodes
    When smugglr mesh keygen appends a second key on the first node only
    Then the first node's changes are signed with the newer key
    And the first node still accepts a change the second node signs with the older key

  @criterion-01a175e5-f67e-7e00-87b3-80b1181b1682 @module-mesh
  Scenario: a key never appears in output
    Given two nodes running smugglr mesh with one key file
    When a row is written and a change signed with an unknown key arrives
    Then neither node's output or errors contain the key
    And the record names the key only by its key_id

  @criterion-01a17646-71f8-7dd0-8860-1e64e558f4b7 @module-mesh
  Scenario: a flood is paced, not dropped
    Given two nodes running smugglr mesh
    When 500,000 rows are written at once on the first node
    Then the second node holds all 500,000 once acknowledgements stop
    And neither node's socket reports a datagram dropped for a full buffer

  @criterion-01a17646-71f8-7dd0-8860-1e73cea8e31b @module-mesh
  Scenario: received changes are applied in batches
    Given two nodes running smugglr mesh
    When 50,000 rows are written at once on the first node
    Then the second node applies them in transactions of at most 20,000 changes, not one per change

  @criterion-01a176cc-730a-70c0-a641-dce0f9d2d785 @module-mesh
  Scenario: first sends are unicast and a lost copy is resent at once
    Given two nodes running smugglr mesh that have heard each other
    When 50,000 rows are written at once on the first node, and the relay drops one datagram in ten
    Then the first node sends each change's first copy unicast to the second node
    And each lost copy is applied on the second node within one second of its loss
    And while first copies are still waiting to be sent, resends take no more than a quarter of what the first node sends

  @criterion-01a176cc-730a-70c0-a641-dcff52054467 @module-mesh
  Scenario: the window shrinks on congestion, not on a lost datagram
    Given two nodes running smugglr mesh, and a relay that drops one datagram in ten
    When 50,000 rows are written at once on the first node
    Then the first node's send window never halves for a lost datagram

  @criterion-01a176d8-f51b-73b0-b21e-f433d87c812f @module-mesh
  Scenario: peers named in config keep in step without broadcast
    Given two nodes running smugglr mesh on a relay that passes no broadcast, each naming the other in its peers setting
    When a row is written on the first node
    Then the second node holds that row

  @criterion-01a17782-0bc1-7e61-8719-715911ed27bc @module-mesh
  Scenario: repair continues after the first sends run out
    Given two nodes running smugglr mesh, and a relay that drops one datagram in ten
    When 50,000 rows are written at once on the first node and every first copy has been sent
    Then the first node keeps resending until the second node holds all 50,000 rows

  @criterion-01a17782-0bc1-7e61-8719-71661f5e4c21 @module-mesh
  Scenario: a burst's last change is repaired like its first
    Given two nodes running smugglr mesh with the backpressure setting at 1 MB, and a relay that drops one datagram in ten
    When 50,000 rows are written at once on the first node
    Then the second node holds the last row written within one second of its latest loss

  @criterion-01a17782-0bc1-7e61-8719-71785d97eff3 @module-mesh
  Scenario: a node back from past the sunset says how to catch up
    Given a node whose last run ended longer ago than the sunset
    When it starts smugglr mesh
    Then it prints that it has been away longer than the sunset
    And it names smugglr stash and smugglr retrieve as the way to catch up
    And it keeps running and applies new changes

  @criterion-01a177cf-dd00-79b1-ae49-0e7c363885b1 @module-mesh
  Scenario: a stopped change is named once and not resent
    Given two nodes running smugglr mesh with --sync-mode stop
    When both nodes change the same row at once
    Then each node names the conflict in its record once
    And neither node resends that change after it is acknowledged

  @criterion-01a150da-4790-7900-b298-053869017f14 @module-front-ends
  Scenario: replay re-sends a logged change, and an unknown hash is a usage error
    Given a mesh node whose dropped log holds a change
    When the agent runs smugglr mesh with --replay and that change's hash
    Then the change is sent again with a fresh sunset
    And running smugglr mesh with --replay and a change hash not in the dropped log exits 2

  @criterion-01a17995-a5f3-7fb0-98e5-9be9f88771d5 @module-mesh
  Scenario: a large row crosses whole
    Given two nodes running smugglr mesh
    When a row holding a 400 KB text value and a 1.5 KB blob, both under both nodes' value limits is written on the first node
    Then the second node holds the row, byte for byte the same

  @criterion-01a17995-a5f3-7fb0-98e5-9c1ae6a7bd54 @module-mesh
  Scenario: only missing parts are resent
    Given two nodes running smugglr mesh, and a relay that drops one datagram in ten
    When a row holding a 2 MB value is written on the first node
    Then the second node holds the row whole
    And the first node resent only the parts the second node had not acknowledged

  @criterion-01a179b5-5e77-78f2-a89d-f9a5c5aa4cdf @module-mesh
  Scenario: a value over the limit is refused and named
    Given two nodes running smugglr mesh, the second with max_value set to 1 MB
    When a row holding a 2 MB value and then a small row are written on the first node
    Then the record names the 2 MB value as over the second node's limit
    And the second node holds the small row

  @criterion-01a17503-2aaa-7282-89c3-a529885c94d5 @module-mesh
  Scenario: a second node with a taken name does not join
    Given a node named puck running smugglr mesh
    When a second node also named puck starts smugglr mesh with the same key file
    Then the second node exits without joining
    And it says the name puck is taken

  @criterion-01a17503-2aaa-7282-89c3-a536ccbe4266 @module-mesh
  Scenario: a change under a node's own name that it did not make stops it
    Given two nodes both named rzr that started out of reach of each other
    When they come within reach and one writes a row
    Then the other stops
    And its record names the clash over the name rzr

  @criterion-01a14bed-9a8e-76b2-a155-473319d47754 @module-mesh
  Scenario: wazzup catches a sleeper up
    Given three nodes running smugglr mesh, and one asleep while rows changed on the others, for less than the sunset
    When it wakes and says wazzup
    Then it holds the same rows as the others

  @criterion-01a14bed-9a8e-76b2-a155-475bf7ee3f47 @module-mesh
  Scenario: a node gone for good is taken off
    Given three nodes running smugglr mesh, one of them gone for good with changes still unacknowledged by it
    When a person runs smugglr mesh remove with that node
    Then its peers no longer send those changes to it

  @criterion-01a15061-2bcb-7fa3-a7fc-399685aa60dd @module-mesh
  Scenario: a wazzup batch larger than one datagram
    Given three nodes running smugglr mesh, one waking with more unacknowledged changes than fit one datagram
    When it says wazzup and one part of its batch is lost
    Then every part is answered, each datagram is at most about 1,200 bytes, and the lost part was sent again

  @criterion-01a2c4cc-fa5d-7702-8fe3-f4294df88239 @module-mesh
  Scenario: a mesh on 2jz-gte
    Given two nodes whose config names the engine 2jz-gte, and the second's rows are stamped by a clock two minutes ahead
    When the second sends a row, and a program on the first adds a row, edits another, and commits one it stamped five minutes ago
    Then both nodes hold all four
