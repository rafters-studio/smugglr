# Generated from the legion requirement. Do not hand-edit this file.
Feature: a phone and a laptop that are never on together are kept in step

  @criterion-01a14bed-8b9b-7142-a602-8259446821d2
  @criterion-01a14bed-8b9b-7142-a602-826a1c1b0307
  @criterion-01a14bed-8b9b-7142-a602-827598740c04
  @criterion-01a14bed-8f07-7733-a156-723b8b4a8e43
  @criterion-01a14bed-9269-7893-82f2-aaf1da3281ad
  @criterion-01a14bed-926a-7953-bd04-7901547acd68
  @criterion-01a14bed-926a-7953-bd04-791522660147
  @criterion-01a14bed-926a-7953-bd04-7927453cb6af
  @criterion-01a14bed-926a-7953-bd04-7962a67e508a
  @criterion-01a14bf0-f2d3-7901-b361-0b15196dbcda
  @criterion-01a14c16-8850-7433-90d3-21642a072ec8
  @criterion-01a14c16-8850-7433-90d3-217c768902e8
  @criterion-01a16446-b84a-7853-ab1a-00295cf52e6f
  @module-multi @module-smugglr-core
  Scenario Outline: each leaves what it changed, and takes what the others left
    Given her notes on a laptop, and a phone and a tablet with the same tables and no rows, each in <place>
    When the laptop leaves a first blob for the phone and the tablet
    Then it holds every row, and lasts 12 hours
    When the phone takes the first blob
    Then the phone has the laptop's notes, and the tablet still needs the blob
    When the tablet takes it, the phone crossed off
    Then the tablet has the laptop's notes, and nobody needs the blob
    When she edits a note, adds one and deletes one on the laptop, and it leaves a second blob
    Then it holds those three changes and nothing else
    When the phone takes the second blob
    Then the phone has the laptop's notes, and it names the note deleted
    When the phone takes the second blob
    Then it is done, and nothing has changed
    When the phone and then the laptop edit the note she added, and leave a third blob and a fourth
    And the tablet takes the fourth blob
    Then it waits for the one before, names the note, and nothing has changed
    When the tablet takes the third blob, then the fourth, then the second, and each again until it is done
    Then all three have the same notes
    When the tablet takes the third blob
    Then it is done, and nothing has changed
    When the tablet leaves a blob, having changed nothing itself
    Then it holds no change
    When a new phone takes every blob in the folder at once
    Then it has the same notes as the others
    When the tablet leaves a whole blob, and a place with the same tables and no rows takes it
    Then it has every note and line

    Examples:
      | place               |
      | a file              |
      | an HTTP-SQL service |

  @criterion-01a14bed-8b9b-7142-a602-828f43bee50a
  @criterion-01a14bed-8b9b-7142-a602-829b6116b3dc
  @criterion-01a14bed-8b9b-7142-a602-82bb0da58d92
  @criterion-01a14bed-8b9b-7142-a602-82c67fa3a0e4
  @criterion-01a14bed-926a-7953-bd04-79386c1aed3c
  @criterion-01a14c16-8548-7450-a180-5ddc2813fa39
  @criterion-01a14c1a-643f-75f3-830d-ea50923ff560
  @module-multi @module-smugglr-core
  Scenario: two change one note, a blob is not what it was, and no row is lost
    Given her notes on a laptop, a phone and a tablet, in step
    When the laptop cannot write its blob where it is told to
    Then it says so, and the next blob holds the change
    When the phone takes that blob with another key
    Then it is refused, each row named, and nothing has changed
    When somebody alters the head of that blob, or anything in a whole one, and the phone takes it
    Then each is refused, and nothing has changed
    When somebody alters one change in that blob, and the phone and the tablet take it
    Then that change is refused and its row named, and the other is taken
    When the phone's lines have a column more, and it takes that blob
    Then it stops and names the new column, and nothing has changed
    When the column is gone again, and the phone and the tablet take that blob
    Then all three have the same notes
    When the laptop and the phone edit one note, each leaves a blob, and each takes the other's
    Then each stops and names the note, and nothing has changed
    When the tablet takes the laptop's blob, and then the phone's
    Then it stops at the second, and keeps the laptop's
    When the phone takes the laptop's again, and says the last edit stays
    Then it is done, and nothing has changed
    When the laptop and the tablet take the phone's again, and say the last edit stays
    Then all three have the phone's note, and both name the one it replaced
    When she deletes a note on the laptop that she edits on the phone, each takes the other's blob, and a new tablet takes both
    Then each stops and names the note she deleted, and nothing has changed
    When a phone she had before holds an old copy of a note, and takes a whole blob from the laptop
    Then it stops and names the note, takes the rest, and keeps its copy
    When that phone takes it again, and says the last edit stays
    Then it cannot read the dates, says what line to add, and nothing has changed
    When she adds the line, and that phone takes it again
    Then it has the laptop's notes, and names the one it replaced

  @criterion-01a14bed-8f07-7733-a156-71fb273f8cf0
  @criterion-01a14bed-8f07-7733-a156-720873663ba7
  @criterion-01a14bed-8f07-7733-a156-721eff97fc9b
  @criterion-01a14bed-8f07-7733-a156-7223f898d11d
  @criterion-01a14bed-8f07-7733-a156-7248df4e74eb
  @criterion-01a14bed-8f07-7733-a156-725870c0e2db
  @criterion-01a14bed-8f07-7733-a156-726cbde362f5
  @criterion-01a14bed-8f07-7733-a156-7271350ba4df
  @criterion-01a14bed-926a-7953-bd04-7959049575d8
  @criterion-01a14c16-8548-7450-a180-5de11d14d3df
  @criterion-01a150da-3bf1-7892-a858-85b9a265d175
  @criterion-01a1638c-55d7-7623-b420-fccf1a159557
  @module-multi @module-smugglr-core
  Scenario: a deleted note stays deleted, and a device that was away too long catches up
    Given her notes on a laptop, a phone and a tablet, in step
    When the laptop adds a note and then edits it, the phone takes both blobs and deletes it, and the tablet takes the delete first
    And the tablet takes the note, and then the edit
    Then each is dropped, named with its hash, and the tablet does not have the note
    When a new phone takes a whole blob from the tablet, and then the note
    Then it is dropped there too
    When the laptop takes the delete, makes the note again, and the phone takes that
    Then it is dropped and named, the laptop has the note, and the phone does not
    When the phone replays it by its hash
    Then the phone has the note, and nothing is dropped
    When the phone replays it again
    Then it says it holds no such change, and nothing has changed
    When the tablet goes away with two edits, one it leaves in a blob that lasts a second, as do all the others leave meanwhile
    And the laptop makes a note again that the phone deleted meanwhile, and the phone takes it
    Then the phone has that note again
    When the tablet takes an edit whose first half it missed
    Then it is dropped, for its sunset passed, and nothing has changed
    When the tablet takes the whole blobs left meanwhile, one of them from a place with no rows
    Then each is refused as past its sunset, and nothing has changed
    When the phone takes the tablet's edit of the note it deleted
    Then it is dropped, for its sunset passed, and nothing has changed
    When the phone replays that edit
    Then it stops as an edit of a deleted note, and nothing has changed
    When the laptop leaves a whole blob, and the phone and the tablet take it
    Then both have the laptop's notes and no more, and the tablet its own edit beside
    When the tablet leaves a blob, and the laptop and the phone take it
    Then it holds that edit alone, and all three have the same notes

  @module-multi
  Scenario: what is hers alone stays, and what is not a blob or a key is refused
    Given her notes on a laptop, a phone and a tablet, in step
    When the tablet adds a note and deletes one, and before it leaves them takes a whole blob with an edit from the laptop
    Then it has the laptop's edit and its own note, and not the one it deleted
    When the tablet leaves a blob, the laptop takes it, and the phone takes it before the whole blob
    Then it holds those two changes alone, and all three have the same notes
    When the laptop and later the phone leave a whole blob, and the tablet and a new phone take the later one first
    Then both have the phone's notes, not what was before them
    When a new tablet takes both from their folder at once, and the laptop takes the phone's
    Then it is the same there
    When the tablet deletes a note the laptop edits, and takes a whole blob from it
    Then it stops and names the note, which stays deleted
    When the laptop has a table the phone lacks, and the phone takes a blob from it
    Then it stops and names the table, and nothing has changed
    When the phone has the table too, she has smugglr ignore it, and the phone takes the blob again
    Then it is taken but for that table, which stays empty
    When the laptop leaves another blob
    Then it holds nothing of the ignored table
    When a desktop and a new phone each leave a first blob of notes of their own, and each takes the other's
    Then both have the notes of both, and so has a third that takes the two
    When there is a file in the folder that is not a blob, and one that only looks like one
    Then the first is passed over, and the second is refused by its name
    When the key file holds the key as 32 bytes, and then a byte less
    Then the first is taken as the key, and the second is refused by its name
