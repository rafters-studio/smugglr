//! Retrieve: verify blobs and apply them by the envelope rules, in any
//! order.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use smugglr_core::change::{Change, op};
use smugglr_core::envelope::{
    self, Arrival, Envelope, Here, Steered, receive, receive_replayed, unread_between,
};
use smugglr_core::hex::{hex, unhex};
use smugglr_core::plan::{Hashes, Side, SyncMode};
use smugglr_core::record::{
    self, CHANGED_HERE_AND_IN_BLOB, Dropped, EDIT_VERSUS_DELETE, Key as Named, MOVED_HERE, Moves,
    PAST_SUNSET, REFUSED, Record, WAITING, with_unread,
};
use smugglr_core::shape::Mismatch;
use smugglr_core::steering::further_on;
use smugglr_memory::{Device, Row};
use smugglr_place::{Key, Place, Table, landed};

use crate::{Blob, Error, Settings, columns, hashes, rows, stamp, tables};

/// Retrieves `blobs` into `place`: each blob's header stamps are checked
/// against the place's tables first, and any difference stops the run before
/// a change is applied. Whole blobs are taken first: every row not changed
/// here since this device's last stash becomes the blob's, and the blob's
/// graveyard joins the device's. Every other blob's envelopes are then
/// received together, in turn until no more apply, so blobs apply in any
/// order. The record is done when every change was applied, skipped or
/// dropped at its sunset or the graveyard. With one blob, it names the
/// blob's targets that remain: its targets less `crossed_off` and this
/// device.
///
/// # Errors
/// When the place cannot be read or written, a table has no primary key,
/// or what the device keeps cannot be read or written.
pub fn retrieve(
    place: &mut dyn Place,
    blobs: &[Blob],
    settings: &Settings,
    crossed_off: &[String],
) -> Result<Record, Error> {
    let remaining = match blobs {
        [blob] => Some(
            blob.targets
                .iter()
                .filter(|target| **target != settings.node && !crossed_off.contains(target))
                .cloned()
                .collect(),
        ),
        _ => None,
    };
    let (mut accepted, mut refused) = (Vec::new(), Vec::new());
    for blob in blobs {
        match refusal(blob, settings) {
            Some(why) => refused.push((blob, why)),
            None => accepted.push(blob.clone()),
        }
    }
    let blobs = accepted.as_slice();
    let (tables, ignored) = tables(place, settings)?;
    if let Some(mismatch) = mismatch(blobs, &tables, &ignored) {
        let mut record = Record::shape_mismatch(mismatch, ignored, false);
        record.targets_remaining = remaining;
        return Ok(record);
    }
    let mut run = Run::open(place, tables, settings)?;
    for (blob, why) in refused {
        run.refuse(blob, why);
    }
    for blob in blobs.iter().filter(|blob| blob.whole) {
        run.take_whole(place, blob, settings)?;
    }
    let envelopes = blobs
        .iter()
        .filter(|blob| !blob.whole)
        .flat_map(|blob| &blob.changes)
        .filter(|envelope| run.tables.contains_key(&envelope.change.table))
        .cloned()
        .collect();
    run.receive_all(place, envelopes, settings)?;
    let mut record = run.finish(place, ignored, settings)?;
    record.targets_remaining = remaining;
    Ok(record)
}

/// Replays the change the dropped log names by `change`, its change hash as
/// hex (FR-SMUGGLR-076): re-sends it with a fresh sunset, overriding the
/// drop, and decides it like any change. The record names it under
/// `replayed`.
///
/// # Errors
/// [`Error::NotDropped`] when the dropped log holds no such change; and as
/// [`retrieve`] does.
pub fn replay(place: &mut dyn Place, change: &str, settings: &Settings) -> Result<Record, Error> {
    let (tables, ignored) = tables(place, settings)?;
    let mut run = Run::open(place, tables, settings)?;
    run.replayed = true;
    let not_dropped = || Error::NotDropped(change.to_owned());
    let hash: [u8; 32] = unhex(change)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(not_dropped)?;
    let sunset = settings.now.saturating_add(settings.graveyard);
    let resent = envelope::replay(&run.device.dropped, &hash, sunset, &settings.key)
        .ok_or_else(not_dropped)?;
    // Re-sent, it leaves the log; dropped again, it goes back in.
    run.device.dropped.retain(|logged| logged.signature != hash);
    run.receive_all(place, vec![resent], settings)?;
    let mut record = run.finish(place, ignored, settings)?;
    record.replayed = Some(hex(&hash));
    Ok(record)
}

impl Run {
    /// A run of `place`, whose tables are `tables`, with what the device
    /// keeps.
    fn open(place: &dyn Place, tables: Vec<Table>, settings: &Settings) -> Result<Self, Error> {
        Ok(Self {
            device: Device::open(&*settings.store, place.address())?,
            tables: tables
                .into_iter()
                .map(|table| (table.name.clone(), table))
                .collect(),
            ..Self::default()
        })
    }

    /// Checks every row written reads back as written, keeps what the device
    /// keeps, and returns the record.
    fn finish(
        self,
        place: &mut dyn Place,
        ignored: BTreeSet<String>,
        settings: &Settings,
    ) -> Result<Record, Error> {
        let mut run = self;
        let mut done = BTreeMap::new();
        let written: Vec<String> = run.expected.keys().cloned().collect();
        for name in written {
            let table = &run.tables[&name];
            let read = hashes(place, table)?;
            let unmatched: Vec<Key> = run.expected[&name]
                .iter()
                .filter(|(key, to)| read.get(*key) != to.as_ref())
                .map(|(key, _)| key.clone())
                .collect();
            if !unmatched.is_empty() {
                done.insert(name, record::not_read_back(unmatched));
            }
        }
        for (name, moves) in std::mem::take(&mut run.moves) {
            done.entry(name).or_insert(record::Table::Moved(moves));
        }
        for (name, named) in std::mem::take(&mut run.named) {
            let why = named.first().map_or(WAITING, |(_, why)| why);
            let why = with_unread(why, run.unread.get(&name).map(String::as_str));
            let rows = named
                .into_iter()
                .filter(|(key, _)| !key.is_empty())
                .map(|(key, _)| Named(key))
                .collect();
            let stopped = record::Table::Stopped {
                rows,
                not_read_back: Vec::new(),
                moved: None,
                why,
            };
            done.entry(name)
                .and_modify(|table| {
                    if !matches!(table, record::Table::Stopped { .. }) {
                        *table = stopped.clone();
                    }
                })
                .or_insert(stopped);
        }
        run.device.save(&*settings.store, settings.now)?;
        let mut record = Record::new(done, ignored, false, None);
        record.dropped = run.dropped;
        Ok(record)
    }
}

/// Why `blob` is refused whole, with nothing of it applied: its header's
/// signature fails, or it is whole and one of its envelopes fails its
/// signature, or it is whole and past the blob's own sunset in its header
/// (FR-SMUGGLR-076), so an old whole blob, even an empty one, cannot roll a
/// device back. An envelope past its own sunset inside a live whole blob
/// never refuses the blob; taking it skips that envelope alone. `None` when
/// it is not refused.
fn refusal(blob: &Blob, settings: &Settings) -> Option<&'static str> {
    if !blob.verify(&settings.key) {
        return Some(REFUSED);
    }
    if !blob.whole {
        return None;
    }
    if blob
        .changes
        .iter()
        .chain(&blob.graveyard)
        .any(|envelope| !envelope.verify(&settings.key))
    {
        Some(REFUSED)
    } else if settings.now > blob.sunset {
        Some(PAST_SUNSET)
    } else {
        None
    }
}

/// The first table whose stamp in a blob's header differs from the place's,
/// or that the place does not hold.
fn mismatch(blobs: &[Blob], tables: &[Table], ignored: &BTreeSet<String>) -> Option<Mismatch> {
    blobs
        .iter()
        .flat_map(|blob| &blob.stamps)
        .filter(|(name, _)| !ignored.contains(*name))
        .find_map(
            |(name, arrived)| match tables.iter().find(|table| &table.name == name) {
                None => Some(Mismatch::Table {
                    table: name.clone(),
                    only_in: Side::Source,
                }),
                Some(table) if stamp(table) != *arrived => Some(Mismatch::Stamps {
                    table: name.clone(),
                    columns: columns(table),
                    stamp: stamp(table),
                    arrived: *arrived,
                }),
                Some(_) => None,
            },
        )
}

/// What a retrieve has done so far.
#[derive(Debug, Default)]
struct Run {
    device: Device,
    tables: BTreeMap<String, Table>,
    /// Each table's hashes here, as read and then as written.
    here: BTreeMap<String, Hashes>,
    moves: BTreeMap<String, Moves>,
    /// Rows not done, by table, each with why.
    named: BTreeMap<String, Vec<(Key, &'static str)>>,
    /// The tables where a row stopped on a steering value that cannot be
    /// read, each with why (FR-SMUGGLR-088).
    unread: BTreeMap<String, String>,
    /// Each row written and the hash it must read back with.
    expected: BTreeMap<String, BTreeMap<Key, Option<[u8; 16]>>>,
    dropped: Vec<Dropped>,
    /// The run replays a change from the dropped log: the graveyard does
    /// not drop it.
    replayed: bool,
}

impl Run {
    /// Reads the hashes of `name` here, once.
    fn load(&mut self, place: &mut dyn Place, name: &str) -> Result<(), Error> {
        if !self.here.contains_key(name)
            && let Some(table) = self.tables.get(name)
        {
            let read = hashes(place, table)?;
            self.here.insert(name.to_owned(), read);
        }
        Ok(())
    }

    /// Names every table a refused blob holds, with each of its rows.
    fn refuse(&mut self, blob: &Blob, why: &'static str) {
        let names: Vec<String> = blob
            .stamps
            .keys()
            .filter(|name| self.tables.contains_key(*name))
            .cloned()
            .collect();
        for name in names {
            self.name(&name, &[], why);
            for envelope in blob.changes.iter().filter(|e| e.change.table == name) {
                self.name(&name, &envelope.change.key, why);
            }
        }
    }

    fn name(&mut self, table: &str, key: &[String], why: &'static str) {
        self.named
            .entry(table.to_owned())
            .or_default()
            .push((key.to_vec(), why));
    }

    /// Notes when `change` stopped because its steering value or the one
    /// `here` cannot be read.
    fn note_unread(&mut self, change: &Change, here: Option<&Steered>, settings: &Settings) {
        let column = settings.steering.column(&change.table).unwrap_or_default();
        if let Some(why) = here.and_then(|here| unread_between(change, here, column)) {
            self.unread.entry(change.table.clone()).or_insert(why);
        }
    }

    /// Writes `changes` to `name`, and returns whether each landed.
    fn write(
        &mut self,
        place: &mut dyn Place,
        name: &str,
        changes: &[Change],
    ) -> Result<Vec<bool>, Error> {
        let Some(table) = self.tables.get(name).filter(|_| !changes.is_empty()) else {
            return Ok(vec![false; changes.len()]);
        };
        let written = place.write(table, changes)?;
        let landed = landed(changes, &written);
        for (change, landed) in changes.iter().zip(&landed) {
            if !landed {
                self.name(name, &change.key, MOVED_HERE);
                continue;
            }
            set(
                self.here.entry(name.to_owned()).or_default(),
                &change.key,
                change.to,
            );
            let moves = self.moves.entry(name.to_owned()).or_default();
            if change.to.is_some() {
                moves.to_target += 1;
            } else {
                moves.deleted_in_target.push(Named(change.key.clone()));
            }
            self.expected
                .entry(name.to_owned())
                .or_default()
                .insert(change.key.clone(), change.to);
        }
        Ok(landed)
    }

    /// Takes a whole blob: every row not changed here since the last stash
    /// becomes the blob's, and its graveyard joins the device's. This
    /// device's own changes since its last stash stay, for its next stash,
    /// unless the blob's copy also differs from the row at that stash (on a
    /// first retrieve, any row held here that differs): that row is decided
    /// by `--sync-mode` and named, overwritten or stopped (FR-SMUGGLR-071).
    /// An envelope past its own sunset is dead (FR-SMUGGLR-076): its row is
    /// left as it is here, and a dead tombstone is not kept.
    fn take_whole(
        &mut self,
        place: &mut dyn Place,
        blob: &Blob,
        settings: &Settings,
    ) -> Result<(), Error> {
        let now = settings.now;
        let mut rows: BTreeMap<&str, BTreeMap<&Key, &Envelope>> = BTreeMap::new();
        let mut dead: BTreeMap<&str, BTreeSet<&Key>> = BTreeMap::new();
        for envelope in &blob.changes {
            let change = &envelope.change;
            if !self.tables.contains_key(&change.table) {
                continue;
            }
            if now > envelope.sunset {
                dead.entry(&change.table).or_default().insert(&change.key);
                continue;
            }
            // Every envelope of a whole blob verified before it was taken.
            rows.entry(&change.table)
                .or_default()
                .insert(&change.key, envelope);
        }
        let names: Vec<String> = blob
            .stamps
            .keys()
            .filter(|name| self.tables.contains_key(*name))
            .cloned()
            .collect();
        for name in names {
            self.load(place, &name)?;
            let here = self.here.get(&name).cloned().unwrap_or_default();
            let at_stash = self.device.baseline.remove(&name).unwrap_or_default();
            let mut baseline = at_stash.clone();
            let dead = dead.remove(name.as_str()).unwrap_or_default();
            // A row changed here since the last stash, or whose envelope in
            // the blob is dead, is left as it is here.
            let own = |key: &Key| here.get(key) != at_stash.get(key) || dead.contains(key);
            let theirs = rows.remove(name.as_str()).unwrap_or_default();
            let mut changes = Vec::new();
            // Changed here and in the blob since the last stash, each to a
            // different copy: `--sync-mode` decides.
            let conflicts: Vec<Envelope> = theirs
                .iter()
                .filter(|(key, envelope)| {
                    let to = envelope.change.to;
                    own(key) && to != at_stash.get(**key).copied() && to != here.get(**key).copied()
                })
                .map(|(_, envelope)| (*envelope).clone())
                .collect();
            let overwriting = self.overwrites(place, &name, &conflicts, &here, settings)?;
            for (key, envelope) in &theirs {
                let (from, to) = (here.get(*key).copied(), envelope.change.to);
                if (!own(key) || overwriting.contains(*key)) && from != to {
                    changes.push(Change {
                        op: op(from, to),
                        from,
                        ..envelope.change.clone()
                    });
                }
            }
            for (key, hash) in &here {
                if !own(key) && !theirs.contains_key(key) {
                    changes.push(Change {
                        op: op(Some(*hash), None),
                        table: name.clone(),
                        key: key.clone(),
                        from: Some(*hash),
                        to: None,
                        values: Vec::new(),
                    });
                }
            }
            let landed = self.write(place, &name, &changes)?;
            let landed: BTreeSet<Key> = changes
                .into_iter()
                .zip(landed)
                .filter_map(|(change, landed)| landed.then_some(change.key))
                .collect();
            for key in overwriting.into_iter().filter(|key| landed.contains(key)) {
                let moves = self.moves.entry(name.clone()).or_default();
                moves.overwritten_in_target.push(Named(key));
            }
            for key in here.keys().chain(theirs.keys().copied()) {
                if own(key) {
                    continue;
                }
                let to = theirs.get(key).and_then(|envelope| envelope.change.to);
                let unchanged = here.get(key).copied() == to;
                if !unchanged && !landed.contains(key) {
                    continue;
                }
                self.device.last_from.remove(&(name.clone(), key.clone()));
                set(&mut baseline, key, to);
            }
            self.device.baseline.insert(name, baseline);
        }
        // The graveyard verified before the blob was taken (`refusal`); a
        // tombstone past its own sunset is dead, and skipped on its own.
        for tombstone in &blob.graveyard {
            let change = &tombstone.change;
            if self.tables.contains_key(&change.table) && now <= tombstone.sunset {
                self.device
                    .graveyard
                    .entry((change.table.clone(), change.key.clone()))
                    .or_insert_with(|| tombstone.clone());
            }
        }
        self.device.stashed = true;
        Ok(())
    }

    /// Decides each of `conflicts`, a whole blob's copies of rows of `name`
    /// changed here and in the blob, by `--sync-mode`, and returns the keys
    /// whose copy in the blob overwrites the row here. Under `last` the copy
    /// whose steering value is further on is kept; every other row is named
    /// stopped.
    fn overwrites(
        &mut self,
        place: &mut dyn Place,
        name: &str,
        conflicts: &[Envelope],
        here: &Hashes,
        settings: &Settings,
    ) -> Result<BTreeSet<Key>, Error> {
        let steering = self.steering(place, conflicts, settings)?;
        let mut overwriting = BTreeSet::new();
        for envelope in conflicts {
            let change = &envelope.change;
            let row: Row = (name.to_owned(), change.key.clone());
            let further = steering.get(&row).and_then(|(at, mine, format)| {
                further_on(change.values.get(*at)?, mine, format.as_ref())
            });
            if further.is_none() {
                self.note_unread(change, steering.get(&row), settings);
            }
            match further {
                Some(Ordering::Greater) => drop(overwriting.insert(change.key.clone())),
                Some(Ordering::Less) => {}
                _ if here.contains_key(&change.key) => {
                    self.name(name, &change.key, CHANGED_HERE_AND_IN_BLOB);
                }
                _ => self.name(name, &change.key, EDIT_VERSUS_DELETE),
            }
        }
        Ok(overwriting)
    }

    /// Receives `pending` together, writes what applies, and receives what
    /// waits again until nothing more applies.
    fn receive_all(
        &mut self,
        place: &mut dyn Place,
        mut pending: Vec<Envelope>,
        settings: &Settings,
    ) -> Result<(), Error> {
        while !pending.is_empty() {
            let names: BTreeSet<String> = pending
                .iter()
                .map(|envelope| envelope.change.table.clone())
                .collect();
            for name in &names {
                self.load(place, name)?;
            }
            let steering = self.steering(place, &pending, settings)?;
            let here = |change: &Change| self.arrives_at(change, &steering);
            let (key, mode, now) = (&settings.key, settings.sync_mode, settings.now);
            let arrivals = if self.replayed {
                receive_replayed(&pending, key, mode, now, here)
            } else {
                receive(&pending, key, mode, now, here)
            };
            let mut applying: BTreeMap<String, Vec<&Envelope>> = BTreeMap::new();
            let mut waiting = Vec::new();
            for (envelope, arrival) in pending.iter().zip(arrivals) {
                let change = &envelope.change;
                let row = (change.table.clone(), change.key.clone());
                match arrival {
                    Arrival::Apply => applying
                        .entry(change.table.clone())
                        .or_default()
                        .push(envelope),
                    Arrival::Skip => {
                        if change.to.is_none() {
                            self.device.graveyard.insert(row, envelope.clone());
                        }
                    }
                    Arrival::Hold => waiting.push(envelope.clone()),
                    Arrival::Stop => {
                        self.note_unread(change, steering.get(&row), settings);
                        let gone = self
                            .here
                            .get(&row.0)
                            .is_none_or(|h| !h.contains_key(&row.1));
                        let why = if gone {
                            EDIT_VERSUS_DELETE
                        } else {
                            CHANGED_HERE_AND_IN_BLOB
                        };
                        self.name(&row.0, &row.1, why);
                    }
                    Arrival::Dropped(reason) => {
                        self.dropped.push(Dropped::new(envelope, reason));
                        if !self
                            .device
                            .dropped
                            .iter()
                            .any(|logged| logged.signature == envelope.signature)
                        {
                            self.device.dropped.push(envelope.clone());
                        }
                    }
                    Arrival::Refused => self.name(&row.0, &row.1, REFUSED),
                }
            }
            let mut applied = false;
            for (name, envelopes) in applying {
                // Each is written over the row as read, or as the one before
                // it leaves it. A conflict `--sync-mode last` keeps replaces a
                // row that is not at the change's `from` (#619).
                let mut at = self.here.get(&name).cloned().unwrap_or_default();
                let mut changes = Vec::new();
                for envelope in &envelopes {
                    let mut change = envelope.change.clone();
                    change.from = at.get(&change.key).copied();
                    change.op = op(change.from, change.to);
                    set(&mut at, &change.key, change.to);
                    changes.push(change);
                }
                let landed = self.write(place, &name, &changes)?;
                for ((envelope, change), landed) in envelopes.iter().zip(changes).zip(landed) {
                    if !landed {
                        continue;
                    }
                    applied = true;
                    self.applied(&name, envelope, change.from);
                    if change.from != envelope.change.from {
                        let moves = self.moves.entry(name.clone()).or_default();
                        moves.overwritten_in_target.push(Named(change.key));
                    }
                }
            }
            if !applied {
                for envelope in &waiting {
                    self.name(&envelope.change.table, &envelope.change.key, WAITING);
                }
                break;
            }
            pending = waiting;
        }
        Ok(())
    }

    /// Keeps what an applied envelope leaves: the key's last applied `from`,
    /// its tombstone, and, when the row had not changed here since the last
    /// stash, its hash at that stash, so the next stash does not carry it
    /// back.
    fn applied(&mut self, name: &str, envelope: &Envelope, before: Option<[u8; 16]>) {
        let change = &envelope.change;
        let row: Row = (name.to_owned(), change.key.clone());
        let baseline = self.device.baseline.entry(name.to_owned()).or_default();
        if baseline.get(&change.key).copied() == before {
            set(baseline, &change.key, change.to);
        }
        self.device.last_from.insert(row.clone(), change.from);
        if change.to.is_none() {
            self.device.graveyard.insert(row, envelope.clone());
        }
    }

    /// The row a change arrives at: its hash here; the `from` of this
    /// device's own change since its last stash, or else of the last change
    /// applied here; its steering value; and its tombstone.
    fn arrives_at(&self, change: &Change, steering: &BTreeMap<Row, Steered>) -> Here {
        let row: Row = (change.table.clone(), change.key.clone());
        let hash = self
            .here
            .get(&change.table)
            .and_then(|here| here.get(&change.key))
            .copied();
        let at_stash = self
            .device
            .baseline
            .get(&change.table)
            .and_then(|baseline| baseline.get(&change.key))
            .copied();
        let before = self.device.last_from.get(&row).copied();
        let (last_from, past) = if self.device.stashed && hash != at_stash {
            let past = [at_stash, before.flatten()];
            (Some(at_stash), past.into_iter().flatten().collect())
        } else {
            (before, Vec::new())
        };
        Here {
            hash,
            last_from,
            past,
            steering: steering.get(&row).cloned(),
            tombstone: self.device.graveyard.get(&row).cloned(),
        }
    }

    /// Under `--sync-mode last`, each pending row's steering value here.
    fn steering(
        &self,
        place: &mut dyn Place,
        pending: &[Envelope],
        settings: &Settings,
    ) -> Result<BTreeMap<Row, Steered>, Error> {
        let mut steering = BTreeMap::new();
        if settings.sync_mode != SyncMode::Last {
            return Ok(steering);
        }
        let mut keys: BTreeMap<&str, Vec<Key>> = BTreeMap::new();
        for envelope in pending {
            let change = &envelope.change;
            keys.entry(&change.table)
                .or_default()
                .push(change.key.clone());
        }
        for (name, keys) in keys {
            let Some(table) = self.tables.get(name) else {
                continue;
            };
            let Some(at) = settings
                .steering
                .column(name)
                .and_then(|column| table.columns.iter().position(|c| c == column))
            else {
                continue;
            };
            for (key, row) in rows(place, table, &keys)? {
                if let Some(value) = row.get(at) {
                    let format = settings.steering.format(name).cloned();
                    steering.insert((name.to_owned(), key), (at, value.clone(), format));
                }
            }
        }
        Ok(steering)
    }
}

/// Sets `key`'s hash in `hashes` to `to`, or removes it when `to` is `None`.
fn set(hashes: &mut Hashes, key: &Key, to: Option<[u8; 16]>) {
    match to {
        Some(to) => drop(hashes.insert(key.clone(), to)),
        None => drop(hashes.remove(key)),
    }
}
