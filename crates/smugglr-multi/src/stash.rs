//! Stash: one envelope per row changed since the device's last stash.

use std::collections::BTreeMap;

use smugglr_core::change::{Change, op};
use smugglr_core::envelope::{Envelope, VERSION};
use smugglr_core::row_hash::row_hash;
use smugglr_memory::Device;
use smugglr_place::{Key, Place};

use crate::{Blob, Error, Settings, hashes, rows, stamp, tables};

/// Stashes `place`: a blob of one signed envelope per row changed since its
/// last stash, a delete for each row deleted since, for `settings.targets`.
/// With `whole`, or when the place never stashed, the blob holds every row
/// and the graveyard instead, with a delete for each row deleted since. `keep` keeps the blob (writes it where the app
/// takes it from); only once it has are the device's hashes kept as at this
/// stash, so a blob that was never kept leaves the next stash carrying every
/// change since the last blob that was.
///
/// # Errors
/// When the place cannot be read, a table has no primary key, `keep` fails
/// ([`Error::Keep`]), or what the device keeps cannot be read or written.
pub fn stash(
    place: &mut dyn Place,
    settings: &Settings,
    whole: bool,
    keep: impl FnOnce(&Blob) -> Result<(), String>,
) -> Result<Blob, Error> {
    let mut device = Device::open(&*settings.store, place.address())?;
    let brought = device.back(settings.now, settings.graveyard);
    let whole = whole || !device.stashed;
    let sunset = settings.now.saturating_add(settings.graveyard);
    let (tables, _) = tables(place, settings)?;
    let mut blob = Blob {
        node: settings.node.clone(),
        targets: settings.targets.clone(),
        whole,
        stamps: BTreeMap::new(),
        changes: Vec::new(),
        graveyard: Vec::new(),
        signature: [0; 32],
        sunset,
    };
    for table in &tables {
        let stamp = stamp(table);
        blob.stamps.insert(table.name.clone(), stamp);
        let now = hashes(place, table)?;
        let before = device.baseline.remove(&table.name).unwrap_or_default();
        let mut baseline = now.clone();
        // Of a row not changed since, a whole stash says what the last change
        // of it known here was made from.
        // A first stash says it of none: that is how it is told to be one.
        let from = |key: &Key, to: [u8; 16]| {
            let row = (table.name.clone(), key.clone());
            match before.get(key).copied() {
                _ if !device.stashed => None,
                Some(before) if before == to => brought.get(&row).copied().flatten(),
                before => before,
            }
        };
        let keys: Vec<Key> = now
            .iter()
            .filter(|(key, hash)| whole || before.get(*key) != Some(*hash))
            .map(|(key, _)| key.clone())
            .collect();
        let values = rows(place, table, &keys)?;
        let mut changes = Vec::new();
        for key in keys {
            match values.get(&key) {
                Some(values) => {
                    let columns: Vec<&str> = values.iter().map(String::as_str).collect();
                    let to = row_hash(&columns);
                    changes.push((key.clone(), from(&key, to), Some(to), values));
                }
                // Deleted while the stash read: the next stash carries it.
                None => match before.get(&key) {
                    Some(hash) => drop(baseline.insert(key, *hash)),
                    None => drop(baseline.remove(&key)),
                },
            }
        }
        let empty = Vec::new();
        for (key, hash) in &before {
            if !now.contains_key(key) {
                changes.push((key.clone(), Some(*hash), None, &empty));
            }
        }
        for (key, from, to, values) in changes {
            let mut envelope = Envelope {
                v: VERSION,
                node: settings.node.clone(),
                change: Change {
                    op: op(from, to),
                    table: table.name.clone(),
                    key: key.clone(),
                    from,
                    to,
                    values: values.clone(),
                },
                targets: settings.targets.clone(),
                sunset,
                txn: None,
                key_id: settings.key_id(),
                stamp,
                signature: [0; 32],
            };
            envelope.sign(&settings.key);
            let row = (table.name.clone(), key);
            let was = before.get(&row.1).copied();
            if was != to {
                device.last_from.insert(row.clone(), was);
            }
            if to.is_none() {
                device.graveyard.insert(row, envelope.clone());
            }
            // A whole blob's deletes are its graveyard.
            if !whole || to.is_some() {
                blob.changes.push(envelope);
            }
        }
        device.baseline.insert(table.name.clone(), baseline);
    }
    if whole {
        blob.graveyard = live(&device, settings.now);
    }
    blob.sign(&settings.key);
    keep(&blob).map_err(Error::Keep)?;
    device.stashed = true;
    device.save(&*settings.store, settings.now)?;
    Ok(blob)
}

/// The device's tombstones still inside their sunset at `now`.
fn live(device: &Device, now: u64) -> Vec<Envelope> {
    let tombstones = device.graveyard.values();
    let live = tombstones.filter(|tombstone| now <= tombstone.sunset);
    live.cloned().collect()
}
