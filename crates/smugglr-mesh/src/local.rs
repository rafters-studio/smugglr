//! The node's own database: finds the rows changed here by comparing each
//! row's hash with its last hash per key, and applies the changes it
//! receives through smugglr-core's one decision path, written through the
//! place in one transaction per table per batch (FR-SMUGGLR-075).
//!
//! What it keeps per key (the last hash, the last applied `from`, and a
//! delete's tombstone) lives in memory and in a journal in smugglr's own
//! files, to which each change appends only the keys it touched. The journal
//! is rewritten once, when the node starts. The same journal is the node's
//! dropped log: every change it drops, envelope and values, kept so it can
//! be replayed (FR-SMUGGLR-076).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::Duration;

use serde_json::{Value, json};
use smugglr_core::change::{Change, op};
use smugglr_core::envelope::{
    self, Arrival, Envelope, Here, VERSION, receive, receive_replayed, unread_between,
};
use smugglr_core::hex::{hex, unhex};
use smugglr_core::ignore::Ignore;
use smugglr_core::plan::Hashes;
use smugglr_core::record::Refused;
use smugglr_core::row_hash::row_hash;
use smugglr_core::shape::{Column, Stamp};
use smugglr_core::steering::{Columns, Moment, Seen};
use smugglr_memory::Store;
use smugglr_place::{Key, Place, Table, ident, landed};

use crate::wire::{Line, RowNow};
use crate::{Error, Settings};

/// A table's row, by its table and key.
type Row = (String, Key);

/// A change to write, and the hash the row must hold for it to land.
type Writing<'a> = (&'a Envelope, Option<[u8; 16]>);

/// What a look for the node's own changes found.
#[derive(Debug, Default)]
pub(crate) struct Changes {
    /// The changes to send, as many as fit the budget.
    pub(crate) found: Vec<Envelope>,
    /// The budget left rows over.
    pub(crate) full: bool,
    /// What the place stood at before a complete look; `None` for a look
    /// that left rows over, or when the place cannot say.
    version: Option<(i64, u64)>,
    /// On 2jz-gte, the furthest steering value read in each table; `None`
    /// for a look that left rows over or read nothing.
    tops: Option<Tops>,
    /// On 2jz-gte, when this look was made, if it read every row.
    whole_at: Option<u64>,
}

/// The furthest steering value, not later than now, read in each table that
/// can be read from it.
type Tops = BTreeMap<String, Moment>;

/// How far before the furthest steering value read 2jz-gte asks for rows:
/// another machine's clock may run ahead, and a program may commit a row some
/// time after it stamped it (FR-SMUGGLR-078 rev 37).
const LATE: Duration = Duration::from_secs(600);

/// How long after every row was read 2jz-gte reads every row again, in
/// seconds, when something was written since: a row changed without its
/// steering value moving waits no longer than this.
const WHOLE: u64 = 600;

/// The value limit of the node whose database is `place` (FR-SMUGGLR-071):
/// the place's own, lowered by the `max_value` setting, and the place's
/// address.
pub(crate) fn limit(place: &dyn Place, settings: &Settings) -> (u64, String) {
    (
        place.value_limit().min(settings.max_value),
        place.address().to_owned(),
    )
}

/// Whether `envelope`, a change to `table`, holds a value over `limit`, the
/// value limit of the place it names; the record names it when it does.
pub(crate) fn refuse(envelope: &Envelope, table: &Table, limit: (u64, &str)) -> bool {
    let Some(refused) = oversized(envelope, table, limit) else {
        return false;
    };
    println!("smugglr mesh: {refused}, from {}", envelope.node);
    true
}

/// The refusal of `envelope`, a change to `table`, when it holds a value
/// over `limit`, the value limit of the place it names.
fn oversized(envelope: &Envelope, table: &Table, (limit, place): (u64, &str)) -> Option<Refused> {
    let change = &envelope.change;
    Refused::find(
        &change.table,
        &table.columns,
        &change.key,
        &change.values,
        (limit, place),
    )
}

/// What one batch of received changes came to, in the batch's order.
#[derive(Debug, Default)]
pub(crate) struct Applied {
    /// The changes the node now has: applied, or already here.
    pub(crate) has: Vec<[u8; 32]>,
    /// Of those, the ones this batch wrote, to echo.
    pub(crate) wrote: Vec<[u8; 32]>,
    /// The changes that wait for their `from` to appear.
    pub(crate) waiting: Vec<Envelope>,
    /// The changes it stopped or dropped: decided, so acknowledged.
    pub(crate) decided: Vec<[u8; 32]>,
}

/// The node's database and what it keeps per key.
#[derive(Debug)]
pub(crate) struct Local {
    store: std::sync::Arc<dyn Store>,
    journal: String,
    tables: BTreeMap<String, Table>,
    baseline: BTreeMap<String, Hashes>,
    last_from: HashMap<Row, Option<[u8; 16]>>,
    tombstones: HashMap<Row, Envelope>,
    /// The waiting changes the record has named, so each is named once.
    held: HashSet<[u8; 32]>,
    /// The changes stopped or dropped the record has named, likewise.
    named: HashSet<[u8; 32]>,
    /// The node's own rows refused for a value over the value limit, at the
    /// hash the record named each at, so each is named once.
    oversized: HashSet<(Row, Option<[u8; 16]>)>,
    /// The dropped log: every change the node dropped, until it is replayed.
    dropped: Vec<Envelope>,
    /// What the place stood at before the last complete look.
    looked: Option<(i64, u64)>,
    /// The furthest steering values read as of the last complete look on
    /// 2jz-gte; `None` until there is one.
    tops: Option<Tops>,
    /// When every row was last read on 2jz-gte.
    whole_at: u64,
    /// Whether a look since then read fewer.
    narrow: bool,
    /// The tables the record has named as read whole, each named once.
    whole: HashSet<String>,
}

impl Local {
    /// The node's database `place`, with what the journal in `folder` keeps.
    /// On the node's first run it notes every row's hash, and so sends none
    /// of the rows already there.
    pub(crate) fn open(
        place: &mut dyn Place,
        settings: &Settings,
        folder: &str,
        now: u64,
    ) -> Result<Self, Error> {
        let mut local = Self {
            store: settings.store.clone(),
            journal: format!("{folder}/rows.jsonl"),
            tables: BTreeMap::new(),
            baseline: BTreeMap::new(),
            last_from: HashMap::new(),
            tombstones: HashMap::new(),
            held: HashSet::new(),
            named: HashSet::new(),
            oversized: HashSet::new(),
            dropped: Vec::new(),
            looked: None,
            tops: None,
            whole_at: 0,
            narrow: false,
            whole: HashSet::new(),
        };
        local.read_tables(place, settings)?;
        match local.store.read(&local.journal)? {
            Some(text) => {
                for line in text.lines() {
                    if let Ok(value) = serde_json::from_str::<Value>(line) {
                        local.replay(&value);
                    }
                }
                local
                    .tombstones
                    .retain(|_, tombstone| now <= tombstone.sunset);
            }
            None => {
                for table in local.tables.values() {
                    let hashes = place.hashes(table)?.into_iter().collect();
                    local.baseline.insert(table.name.clone(), hashes);
                }
            }
        }
        local.rewrite()?;
        Ok(local)
    }

    /// The place's tables, less those ignored.
    fn read_tables(&mut self, place: &mut dyn Place, settings: &Settings) -> Result<(), Error> {
        let ignore = Ignore::new(
            settings
                .ignore
                .iter()
                .map(String::as_str)
                .chain(place.own_tables().iter().copied())
                .map(str::to_owned),
        );
        let (tables, _) = ignore.split(place.tables()?, |table| &table.name);
        if let Some(table) = tables.iter().find(|table| table.key.is_empty()) {
            return Err(Error::Shape(format!(
                "the table {} in {} has no primary key",
                table.name,
                place.address()
            )));
        }
        self.tables = tables
            .into_iter()
            .map(|table| (table.name.clone(), table))
            .collect();
        Ok(())
    }

    fn replay(&mut self, line: &Value) {
        let row = |value: &Value| -> Option<Row> {
            let table = value.get(0)?.as_str()?.to_owned();
            let key = value
                .get(1)?
                .as_array()?
                .iter()
                .map(|column| column.as_str().map(str::to_owned))
                .collect::<Option<Key>>()?;
            Some((table, key))
        };
        let hash = |value: &Value| -> Option<Option<[u8; 16]>> {
            match value.get(2)? {
                Value::Null => Some(None),
                text => Some(Some(unhex(text.as_str()?)?.try_into().ok()?)),
            }
        };
        if let Some(value) = line.get("b")
            && let (Some((table, key)), Some(hash)) = (row(value), hash(value))
        {
            let hashes = self.baseline.entry(table).or_default();
            match hash {
                Some(hash) => drop(hashes.insert(key, hash)),
                None => drop(hashes.remove(&key)),
            }
        } else if let Some(value) = line.get("f")
            && let (Some(row), Some(from)) = (row(value), hash(value))
        {
            self.last_from.insert(row, from);
        } else if let Some(envelope) = line.get("t").and_then(Envelope::from_json) {
            let row = (envelope.change.table.clone(), envelope.change.key.clone());
            self.tombstones.insert(row, envelope);
        } else if let Some(envelope) = line.get("d").and_then(Envelope::from_json) {
            self.log_dropped(envelope);
        }
    }

    /// Writes the journal anew from what is kept: once, when the node starts.
    fn rewrite(&self) -> Result<(), Error> {
        let mut text = String::new();
        for (table, hashes) in &self.baseline {
            for (key, hash) in hashes {
                text.push_str(&json!({"b": [table, key, hex(hash)]}).to_string());
                text.push('\n');
            }
        }
        for ((table, key), from) in &self.last_from {
            text.push_str(&json!({"f": [table, key, from.map(|f| hex(&f))]}).to_string());
            text.push('\n');
        }
        for tombstone in self.tombstones.values() {
            text.push_str(&json!({"t": tombstone.to_json()}).to_string());
            text.push('\n');
        }
        for envelope in &self.dropped {
            text.push_str(&json!({"d": envelope.to_json()}).to_string());
            text.push('\n');
        }
        Ok(self.store.replace(&self.journal, &text)?)
    }

    /// The journal lines for a row brought from `from` to `to` (an applied
    /// change or the node's own), and its tombstone for a delete.
    fn moved_lines(envelope: &Envelope) -> String {
        let change = &envelope.change;
        let (table, key) = (&change.table, &change.key);
        let mut lines = String::new();
        lines.push_str(&json!({"b": [table, key, change.to.map(|t| hex(&t))]}).to_string());
        lines.push('\n');
        lines.push_str(&json!({"f": [table, key, change.from.map(|f| hex(&f))]}).to_string());
        lines.push('\n');
        if change.to.is_none() {
            lines.push_str(&Self::tombstone_line(envelope));
        }
        lines
    }

    fn tombstone_line(envelope: &Envelope) -> String {
        format!("{}\n", json!({"t": envelope.to_json()}))
    }

    /// Keeps in memory that the row now hashes to `to`, brought from `from`.
    fn remember_move(&mut self, envelope: &Envelope) {
        let change = &envelope.change;
        let (table, key) = (&change.table, &change.key);
        let hashes = self.baseline.entry(table.clone()).or_default();
        match change.to {
            Some(to) => drop(hashes.insert(key.clone(), to)),
            None => drop(hashes.remove(key)),
        }
        self.last_from
            .insert((table.clone(), key.clone()), change.from);
        if change.to.is_none() {
            self.remember_tombstone(envelope);
        }
    }

    fn remember_tombstone(&mut self, envelope: &Envelope) {
        let row = (envelope.change.table.clone(), envelope.change.key.clone());
        self.tombstones.insert(row, envelope.clone());
    }

    /// Keeps what a look found, the node's own changes now in its outbox, as
    /// the last hash of each key: written to the journal first, and only then
    /// in memory, so a change that could not be kept is found again. Only then
    /// is the look done, and the next one spared if nothing changes.
    pub(crate) fn keep(&mut self, look: &Changes) -> Result<(), Error> {
        let lines: String = look.found.iter().map(Self::moved_lines).collect();
        self.append(&lines)?;
        for envelope in &look.found {
            self.remember_move(envelope);
        }
        self.looked = look.version;
        if look.tops.is_some() {
            self.tops.clone_from(&look.tops);
            self.whole_at = look.whole_at.unwrap_or(self.whole_at);
            self.narrow = look.whole_at.is_none();
        }
        Ok(())
    }

    fn append(&self, lines: &str) -> Result<(), Error> {
        if lines.is_empty() {
            return Ok(());
        }
        Ok(self.store.append(&self.journal, lines)?)
    }

    /// One envelope per row changed here since it was last noted, signed
    /// with `sign`, as many as fit in `budget` bytes as `weigh` weighs each;
    /// the rows left over are found again on a later look. Also whether the
    /// budget left rows over. Nothing is kept until [`Local::keep`], so a
    /// look that fails part way loses no row.
    /// A change with a value over the value limit (FR-SMUGGLR-071) is
    /// named in the record once and not sent, and its key's last hash stays
    /// as it was, so the next edit that fits starts from a hash its peers
    /// hold.
    /// A place that stands where it did before the last complete look has
    /// nothing new, and its tables are not read (#758).
    /// On 2jz-gte a look reads the rows that may be new, and once [`WHOLE`]
    /// has passed since every row was read, every row again. A table that has
    /// more or fewer rows than the node knows of is read whole at once, which
    /// finds a row that is gone (FR-SMUGGLR-078 rev 38).
    pub(crate) fn changes(
        &mut self,
        place: &mut dyn Place,
        settings: &Settings,
        sign: &[u8; 32],
        now: u64,
        budget: u64,
        weigh: impl Fn(&Envelope) -> u64,
    ) -> Result<Changes, Error> {
        // Asked before the tables are read, so what is committed while they
        // are read is found by the next look.
        let version = place.version()?;
        let due = self.narrow && now.abs_diff(self.whole_at) >= WHOLE;
        if due {
            self.tops = None;
        }
        if !due && version.is_some() && version == self.looked {
            return Ok(Changes {
                version,
                ..Changes::default()
            });
        }
        let (most, address) = limit(place, settings);
        let (mut found, mut spent) = (Vec::new(), 0_u64);
        let mut full = false;
        let mut tops = Tops::new();
        let start = self.tops.is_none();
        let tables: Vec<Table> = self.tables.values().cloned().collect();
        'tables: for table in &tables {
            let stamp = stamp(table);
            let (now_hashes, whole) = if settings.two_jz_gte {
                self.read(place, settings, table, now, &mut tops)?
            } else {
                (place.hashes(table)?.into_iter().collect(), true)
            };
            let empty = Hashes::new();
            let before = self.baseline.get(&table.name).unwrap_or(&empty);
            let mut moved: Vec<(Key, Option<[u8; 16]>)> = now_hashes
                .iter()
                .filter(|(key, hash)| before.get(*key) != Some(*hash))
                .map(|(key, _)| (key.clone(), before.get(key).copied()))
                .collect();
            moved.extend(
                before
                    .iter()
                    .filter(|(key, _)| whole && !now_hashes.contains_key(*key))
                    .map(|(key, hash)| (key.clone(), Some(*hash))),
            );
            for chunk in moved.chunks(1_000) {
                let keys: Vec<Key> = chunk.iter().map(|(key, _)| key.clone()).collect();
                let rows: BTreeMap<Key, Vec<String>> = place
                    .rows(table, &keys)?
                    .into_iter()
                    .map(|row| (table.key_of(&row), row))
                    .collect();
                for (key, from) in chunk {
                    let values = rows.get(key).cloned().unwrap_or_default();
                    let to = rows.get(key).map(|values| {
                        let columns: Vec<&str> = values.iter().map(String::as_str).collect();
                        row_hash(&columns)
                    });
                    if to == *from {
                        continue;
                    }
                    let mut envelope = Envelope {
                        v: VERSION,
                        node: settings.node.clone(),
                        change: Change {
                            op: op(*from, to),
                            table: table.name.clone(),
                            key: key.clone(),
                            from: *from,
                            to,
                            values,
                        },
                        targets: Vec::new(),
                        sunset: now.saturating_add(settings.graveyard),
                        txn: None,
                        key_id: smugglr_multi::key_id(sign),
                        stamp,
                        signature: [0; 32],
                    };
                    envelope.sign(sign);
                    if let Some(refused) = oversized(&envelope, table, (most, &address)) {
                        let row = (table.name.clone(), key.clone());
                        if self.oversized.insert((row, to)) {
                            println!("smugglr mesh: {refused}, from {}", envelope.node);
                        }
                        continue;
                    }
                    let size = weigh(&envelope);
                    if spent + size > budget {
                        full = true;
                        break 'tables;
                    }
                    spent += size;
                    found.push(envelope);
                }
            }
        }
        Ok(Changes {
            found,
            full,
            version: version.filter(|_| !full),
            tops: (settings.two_jz_gte && !full).then_some(tops),
            whole_at: start.then_some(now),
        })
    }

    /// The hashes the 2jz-gte engine reads of `table`: of the rows at or past
    /// the furthest steering value read, less [`LATE`], or of every row while
    /// there is none to read from, as in a direct sync (FR-SMUGGLR-087). Puts
    /// in `tops` the furthest value now read. A value later than `now` is
    /// none to read from: rows stamped until then would be missed.
    fn read(
        &mut self,
        place: &mut dyn Place,
        settings: &Settings,
        table: &Table,
        now: u64,
        tops: &mut Tops,
    ) -> Result<(Hashes, bool), Error> {
        let names = settings.steering.columns(&table.name, &table.columns);
        let steering = Columns {
            names: &names,
            format: settings.steering.format(&table.name),
        };
        let now = Moment::read(&now.to_string(), None);
        // One read before the machine's clock was set back may be later than
        // now, and rows stamped until then would be missed.
        let mut top = self
            .tops
            .as_ref()
            .and_then(|tops| tops.get(&table.name))
            .copied()
            .filter(|top| Some(*top) <= now);
        let mut seen = Seen::default();
        if let Some(from) = top.map(|top| top.earlier(LATE)) {
            let mut hashes = Hashes::new();
            for (key, hash, values) in place.hashes_from(table, &names, from)? {
                let at = seen.take(&table.key, steering, &values);
                top = top.max(at.filter(|_| at <= now));
                if at >= Some(from) {
                    hashes.insert(key, hash);
                }
            }
            if !seen.cursorless && self.accounts_for(place, table, &hashes)? {
                tops.extend(top.map(|top| (table.name.clone(), top)));
                return Ok((hashes, false));
            }
        }
        (top, seen) = (None, Seen::default());
        // Before the rows, so one written meanwhile is at or past the top.
        if !names.is_empty() {
            for values in place.values(table, &names)? {
                let at = seen.take(&table.key, steering, &values);
                top = top.max(at.filter(|_| at <= now));
            }
        }
        let why = if names.is_empty() {
            Some("it has no steering column".to_owned())
        } else if seen.why.is_some() {
            seen.why
        } else if steering.format.is_some() {
            Some("how its steering column's format sorts does not say when it is".to_owned())
        } else if seen.cursorless {
            Some("a steering value does not say when its row changed".to_owned())
        } else {
            tops.extend(top.map(|top| (table.name.clone(), top)));
            None
        };
        if let Some(why) = why
            && self.whole.insert(table.name.clone())
        {
            println!("smugglr mesh: reads {} whole: {why}", table.name);
        }
        let hashes: Hashes = place.hashes(table)?.into_iter().collect();
        self.oversized
            .retain(|((name, key), _)| *name != table.name || hashes.contains_key(key));
        Ok((hashes, true))
    }

    /// Whether `table` has as many rows as the node knows of, those now in
    /// `read` among them. If not, one is gone, or was written with a steering
    /// value too old to be read.
    fn accounts_for(
        &self,
        place: &mut dyn Place,
        table: &Table,
        read: &Hashes,
    ) -> Result<bool, Error> {
        let empty = Hashes::new();
        let known = self.baseline.get(&table.name).unwrap_or(&empty);
        // A row too large to send has no last hash.
        let refused = self.oversized.iter().map(|(row, _)| row);
        let refused = refused.filter(|(name, _)| *name == table.name);
        let others: BTreeSet<&Key> = read
            .keys()
            .chain(refused.map(|(_, key)| key))
            .filter(|key| !known.contains_key(*key))
            .collect();
        let sql = format!("SELECT quote(count(*)) FROM {}", ident(&table.name));
        let rows = place.select(&sql, &[])?.concat().concat();
        Ok(rows == (known.len() + others.len()).to_string())
    }

    /// The row each change's key holds here, as the decision path reads it.
    fn here(
        &self,
        place: &mut dyn Place,
        settings: &Settings,
        envelopes: &[&Envelope],
    ) -> Result<HashMap<Row, Here>, Error> {
        let mut keys: BTreeMap<&str, BTreeSet<Key>> = BTreeMap::new();
        for envelope in envelopes {
            let change = &envelope.change;
            keys.entry(&change.table)
                .or_default()
                .insert(change.key.clone());
        }
        let mut here = HashMap::new();
        for (name, keys) in keys {
            let Some(table) = self.tables.get(name) else {
                continue;
            };
            let format = settings.steering.format(name);
            let steering = settings
                .steering
                .column(name)
                .and_then(|column| table.columns.iter().position(|c| c == column));
            let keys: Vec<Key> = keys.into_iter().collect();
            let rows: BTreeMap<Key, Vec<String>> = place
                .rows(table, &keys)?
                .into_iter()
                .map(|row| (table.key_of(&row), row))
                .collect();
            for key in keys {
                let row = rows.get(&key);
                let hash = row.map(|values| {
                    let columns: Vec<&str> = values.iter().map(String::as_str).collect();
                    row_hash(&columns)
                });
                let at = (name.to_owned(), key);
                // Changed by an app here since the node last noted it, and so
                // sent to nobody.
                let noted = self.baseline.get(name).and_then(|rows| rows.get(&at.1));
                let own = noted.copied() != hash;
                let before = self.last_from.get(&at).copied();
                let (last_from, past) = if own {
                    let past = [noted.copied(), before.flatten()];
                    (Some(noted.copied()), past.into_iter().flatten().collect())
                } else {
                    (before, Vec::new())
                };
                here.insert(
                    at.clone(),
                    Here {
                        hash,
                        last_from,
                        past,
                        steering: steering
                            .and_then(|i| Some((i, row?.get(i)?.clone(), format.cloned()))),
                        tombstone: self.tombstones.get(&at).cloned(),
                    },
                );
            }
        }
        Ok(here)
    }

    /// Tells multi what this node last noted, as if it were a device's last
    /// stash: a mesh node never stashes, and a retrieve takes a whole blob's
    /// copy of each row not changed since, so a row deleted elsewhere does not
    /// come back and a row edited here goes through `--sync-mode`. A row with a
    /// change in `owed`, oldest first, counts as changed here, from before
    /// that change: nobody may have it yet, so a stash must not overwrite it.
    /// Its tombstones are told too, and what brought each row here, unless the
    /// node was `away`: a stash is newer then than all it holds.
    pub(crate) fn note_for_retrieve(
        &self,
        store: &dyn Store,
        address: &str,
        now: u64,
        owed: &[Envelope],
        away: bool,
    ) -> Result<(), Error> {
        let mut device = smugglr_memory::Device::open(store, address)?;
        device.stashed = true;
        device.away = away;
        device.retrieved = now;
        let tombstones = self.live_tombstones(now).into_iter();
        device.graveyard.extend(tombstones.map(|gone| {
            let row = (gone.change.table.clone(), gone.change.key.clone());
            (row, gone)
        }));
        device.last_from.clear();
        if !away {
            let brought = self
                .last_from
                .iter()
                .map(|(row, from)| (row.clone(), *from));
            device.last_from.extend(brought);
        }
        device.baseline.clone_from(&self.baseline);
        let mut seen = HashSet::new();
        for envelope in owed {
            let change = &envelope.change;
            if !seen.insert((change.table.clone(), change.key.clone())) {
                continue;
            }
            let noted = device.baseline.entry(change.table.clone()).or_default();
            match change.from {
                Some(from) => drop(noted.insert(change.key.clone(), from)),
                None => drop(noted.remove(&change.key)),
            }
        }
        device.save(store, now)?;
        Ok(())
    }

    /// The delete envelopes still inside their sunset, which a stash carries so
    /// a node taking it holds their tombstones: a late insert of one of those
    /// keys must not bring the row back there.
    pub(crate) fn live_tombstones(&self, now: u64) -> Vec<Envelope> {
        self.tombstones
            .values()
            .filter(|tombstone| now <= tombstone.sunset)
            .cloned()
            .collect()
    }

    /// Notes what a retrieve of the whole `blob` left: each row that now holds
    /// the blob's copy, or that neither holds, is as last noted, so the node
    /// does not send it to the mesh as its own change. A row it kept apart
    /// from the blob stays different from what was noted, and goes out.
    pub(crate) fn took_stash(
        &mut self,
        place: &mut dyn Place,
        blob: &smugglr_multi::Blob,
    ) -> Result<(), Error> {
        let mut theirs: BTreeMap<&str, BTreeMap<&Key, Option<[u8; 16]>>> = BTreeMap::new();
        for envelope in &blob.changes {
            let change = &envelope.change;
            theirs
                .entry(&change.table)
                .or_default()
                .insert(&change.key, change.to);
        }
        let tables: Vec<Table> = self.tables.values().cloned().collect();
        for table in &tables {
            let now: Hashes = place.hashes(table)?.into_iter().collect();
            let empty = BTreeMap::new();
            let theirs = theirs.get(table.name.as_str()).unwrap_or(&empty);
            let noted = self.baseline.entry(table.name.clone()).or_default();
            let known: BTreeSet<Key> = noted.keys().chain(now.keys()).cloned().collect();
            for key in known {
                let here = now.get(&key).copied();
                if here != theirs.get(&key).copied().flatten() {
                    continue;
                }
                match here {
                    Some(hash) => drop(noted.insert(key.clone(), hash)),
                    None => drop(noted.remove(&key)),
                }
                self.last_from.remove(&(table.name.clone(), key));
            }
        }
        // What a copy taken was made from goes on with it, in a stash made
        // here too.
        for change in blob.changes.iter().map(|copy| &copy.change) {
            let noted = self.baseline.get(&change.table);
            if change.from.is_some()
                && noted.and_then(|rows| rows.get(&change.key)).copied() == change.to
            {
                let row = (change.table.clone(), change.key.clone());
                self.last_from.insert(row, change.from);
            }
        }
        for tombstone in &blob.graveyard {
            self.remember_tombstone(tombstone);
        }
        self.rewrite()
    }

    /// Each of `lines`' rows as it is here, for a wazzup's answer, in order.
    pub(crate) fn rows_now(
        &self,
        place: &mut dyn Place,
        lines: &[Line],
    ) -> Result<Vec<RowNow>, Error> {
        let mut keys: BTreeMap<&str, BTreeSet<Key>> = BTreeMap::new();
        for line in lines {
            keys.entry(&line.table)
                .or_default()
                .insert(line.key.clone());
        }
        let mut hashes: HashMap<Row, [u8; 16]> = HashMap::new();
        for (name, keys) in keys {
            let Some(table) = self.tables.get(name) else {
                continue;
            };
            let keys: Vec<Key> = keys.into_iter().collect();
            for row in place.rows(table, &keys)? {
                let columns: Vec<&str> = row.iter().map(String::as_str).collect();
                hashes.insert((name.to_owned(), table.key_of(&row)), row_hash(&columns));
            }
        }
        Ok(lines
            .iter()
            .map(|line| {
                let row = (line.table.clone(), line.key.clone());
                RowNow {
                    hash: hashes.get(&row).copied(),
                    last_from: self.last_from.get(&row).copied(),
                }
            })
            .collect())
    }

    /// Decides `envelopes`, all verified with `sign` and of tables whose
    /// shape matches, through the one decision path, and writes those that
    /// apply, one transaction per table.
    pub(crate) fn apply(
        &mut self,
        place: &mut dyn Place,
        settings: &Settings,
        sign: &[u8; 32],
        envelopes: &[Envelope],
        now: u64,
    ) -> Result<Applied, Error> {
        self.decide(place, settings, sign, envelopes, now, false)
    }

    /// Replays the change the dropped log holds under the change hash
    /// `hash` (FR-SMUGGLR-076): re-signed with `sign` and a fresh sunset, it
    /// leaves the log and is decided like any change, overriding its drop;
    /// dropped again, it goes back in. What it writes is not noted as the
    /// row's last hash, so the node's next run finds it as its own change
    /// and sends it to its peers; one that waits for its `from` stays in the
    /// log. `None` when the log holds no such change.
    pub(crate) fn replay_dropped(
        &mut self,
        place: &mut dyn Place,
        settings: &Settings,
        sign: &[u8; 32],
        hash: &[u8; 32],
        now: u64,
    ) -> Result<Option<Applied>, Error> {
        let sunset = now.saturating_add(settings.graveyard);
        let Some(resent) = envelope::replay(&self.dropped, hash, sunset, sign) else {
            return Ok(None);
        };
        let at = self
            .dropped
            .iter()
            .position(|logged| &logged.signature == hash);
        let logged = at.map(|at| self.dropped.remove(at));
        self.named.remove(hash);
        let applied = self.decide(place, settings, sign, &[resent], now, true)?;
        // A replay that waits has no one to send it again: it stays logged.
        if !applied.waiting.is_empty()
            && let Some(logged) = logged
        {
            self.log_dropped(logged);
        }
        self.rewrite()?;
        Ok(Some(applied))
    }

    fn decide(
        &mut self,
        place: &mut dyn Place,
        settings: &Settings,
        sign: &[u8; 32],
        envelopes: &[Envelope],
        now: u64,
        replayed: bool,
    ) -> Result<Applied, Error> {
        let refs: Vec<&Envelope> = envelopes.iter().collect();
        let here = self.here(place, settings, &refs)?;
        let mut applied = Applied::default();
        let here = |change: &Change| {
            here.get(&(change.table.clone(), change.key.clone()))
                .cloned()
                .unwrap_or_default()
        };
        let arrivals = if replayed {
            receive_replayed(envelopes, sign, settings.sync_mode, now, here)
        } else {
            receive(envelopes, sign, settings.sync_mode, now, here)
        };
        let (mut moves, mut tombstones): (Vec<Envelope>, Vec<Envelope>) = (Vec::new(), Vec::new());
        let mut dropped = Vec::new();
        let mut applying = Vec::new();
        for (envelope, arrival) in envelopes.iter().zip(arrivals) {
            let change = &envelope.change;
            match arrival {
                Arrival::Apply => applying.push(envelope),
                Arrival::Skip => {
                    if change.to.is_none() {
                        tombstones.push(envelope.clone());
                    }
                    applied.has.push(envelope.signature);
                }
                Arrival::Hold => {
                    let here = here(change).hash;
                    self.hold(
                        envelope,
                        &format!(
                            "its from {} matches nothing here (the row here is {})",
                            short(change.from),
                            short(here)
                        ),
                    );
                    applied.waiting.push(envelope.clone());
                }
                // Decided, so acknowledged, and named once however often
                // a copy arrives (FR-SMUGGLR-078 rev 24).
                Arrival::Stop => {
                    self.name(envelope, &stopped(envelope, &here(change), settings));
                    applied.decided.push(envelope.signature);
                }
                Arrival::Dropped(reason) => {
                    if self.name(
                        envelope,
                        &format!(
                            "dropped a change to {} {:?} from {}: {} (change {})",
                            change.table,
                            change.key,
                            envelope.node,
                            reason.words(),
                            hex(&envelope.signature)
                        ),
                    ) && self.log_dropped(envelope.clone())
                    {
                        dropped.push(envelope.clone());
                    }
                    applied.decided.push(envelope.signature);
                }
                Arrival::Refused => eprintln!(
                    "smugglr mesh: refused a change to {} from {}: key {} is not one this node holds",
                    change.table, envelope.node, envelope.key_id
                ),
            }
        }
        for (name, envelopes) in guarded(applying, here) {
            self.write(place, &name, &envelopes, &mut applied, &mut moves)?;
        }
        if replayed {
            // Left for the next run to find as the node's own change.
            return Ok(applied);
        }
        // The journal first, then memory, as for the node's own changes.
        let lines: String = moves
            .iter()
            .map(Self::moved_lines)
            .chain(tombstones.iter().map(Self::tombstone_line))
            .chain(
                dropped
                    .iter()
                    .map(|envelope| format!("{}\n", json!({"d": envelope.to_json()}))),
            )
            .collect();
        self.append(&lines)?;
        for envelope in &moves {
            self.remember_move(envelope);
        }
        for envelope in &tombstones {
            self.remember_tombstone(envelope);
        }
        Ok(applied)
    }

    /// Writes `envelopes`, all to the table `name`, in one transaction, each
    /// over the row as its guard reads, and notes in `applied` and `moves`
    /// what landed.
    fn write(
        &mut self,
        place: &mut dyn Place,
        name: &str,
        envelopes: &[Writing],
        applied: &mut Applied,
        moves: &mut Vec<Envelope>,
    ) -> Result<(), Error> {
        let Some(table) = self.tables.get(name).cloned() else {
            return Ok(());
        };
        let changes: Vec<Change> = envelopes
            .iter()
            .map(|(envelope, guard)| Change {
                op: op(*guard, envelope.change.to),
                from: *guard,
                ..envelope.change.clone()
            })
            .collect();
        let written = place.write(&table, &changes)?;
        let landed = landed(&changes, &written);
        let read_back = read_back(place, &table, &written.into_iter().collect())?;
        for envelope in misread(envelopes, &landed, &read_back) {
            println!(
                "smugglr mesh: a change to {name} {:?} from {} reads back as {}, not {}",
                envelope.change.key,
                envelope.node,
                short(read_back.get(&envelope.change.key).copied()),
                short(envelope.change.to)
            );
        }
        let (mut makers, mut keys, mut count) = (BTreeSet::new(), BTreeSet::new(), 0);
        for (&(envelope, _), landed) in envelopes.iter().zip(landed) {
            if landed {
                self.held.remove(&envelope.signature);
                moves.push(envelope.clone());
                applied.has.push(envelope.signature);
                applied.wrote.push(envelope.signature);
                makers.insert(envelope.node.as_str());
                keys.insert(envelope.key_id.as_str());
                count += 1;
            } else {
                self.hold(
                    envelope,
                    "the row moved here between the read and the write",
                );
                applied.waiting.push(envelope.clone());
            }
        }
        if count > 0 {
            println!(
                "smugglr mesh: applied {count} {} to {name} from {}, key {}",
                if count == 1 { "change" } else { "changes" },
                makers.into_iter().collect::<Vec<_>>().join(", "),
                keys.into_iter().collect::<Vec<_>>().join(", "),
            );
        }
        Ok(())
    }

    /// Names in the record, once, a change that waits, and why.
    fn hold(&mut self, envelope: &Envelope, why: &str) {
        if self.held.insert(envelope.signature) {
            println!(
                "smugglr mesh: holding a change to {} {:?} from {}: {why}",
                envelope.change.table, envelope.change.key, envelope.node
            );
        }
    }

    /// Prints `line` for `envelope`, a change decided (stopped or dropped),
    /// in the record, once however often a copy of it arrives; whether it
    /// printed.
    fn name(&mut self, envelope: &Envelope, line: &str) -> bool {
        let first = self.named.insert(envelope.signature);
        if first {
            println!("smugglr mesh: {line}");
        }
        first
    }

    /// Keeps `envelope` in the dropped log, once; whether it was new there.
    fn log_dropped(&mut self, envelope: Envelope) -> bool {
        let new = self
            .dropped
            .iter()
            .all(|logged| logged.signature != envelope.signature);
        if new {
            self.dropped.push(envelope);
        }
        new
    }

    /// The table `name` as this node keeps it.
    pub(crate) fn table(&self, name: &str) -> Option<&Table> {
        self.tables.get(name)
    }

    /// Whether `envelope`'s table is one this node keeps, with the same
    /// shape.
    pub(crate) fn same_shape(&self, envelope: &Envelope) -> bool {
        self.tables
            .get(&envelope.change.table)
            .is_some_and(|table| stamp(table) == envelope.stamp)
    }
}

/// The hash each of `keys` reads back as, after a write.
fn read_back(
    place: &mut dyn Place,
    table: &Table,
    keys: &BTreeSet<Key>,
) -> Result<HashMap<Key, [u8; 16]>, Error> {
    let keys: Vec<Key> = keys.iter().cloned().collect();
    Ok(place
        .rows(table, &keys)?
        .into_iter()
        .map(|row| {
            let columns: Vec<&str> = row.iter().map(String::as_str).collect();
            (table.key_of(&row), row_hash(&columns))
        })
        .collect())
}

/// `applying`, in order and by table, each with the hash its row must hold
/// for it to land: the row as `here` reads it, or as the change before it
/// leaves it. A conflict `--sync-mode last` keeps is written over the row
/// here, which is not at the change's `from`; a row that moves after the read
/// still fails the write's guard.
fn guarded<'a>(
    applying: Vec<&'a Envelope>,
    here: impl Fn(&Change) -> Here,
) -> BTreeMap<String, Vec<Writing<'a>>> {
    let mut at: HashMap<Row, Option<[u8; 16]>> = HashMap::new();
    let mut writing: BTreeMap<String, Vec<Writing<'a>>> = BTreeMap::new();
    for envelope in applying {
        let change = &envelope.change;
        let row = (change.table.clone(), change.key.clone());
        let guard = at.get(&row).copied().unwrap_or_else(|| here(change).hash);
        at.insert(row, change.to);
        writing
            .entry(change.table.clone())
            .or_default()
            .push((envelope, guard));
    }
    writing
}

/// The changes among `envelopes` whose rows do not read as they should, of
/// those that `landed`. The read comes after the whole burst, so only a key's
/// last change to land should read back as its `to`.
fn misread<'a>(
    envelopes: &[Writing<'a>],
    landed: &[bool],
    read_back: &HashMap<Key, [u8; 16]>,
) -> Vec<&'a Envelope> {
    let last: HashMap<&Key, &'a Envelope> = envelopes
        .iter()
        .zip(landed)
        .filter(|(_, landed)| **landed)
        .map(|(&(envelope, _), _)| (&envelope.change.key, envelope))
        .collect();
    last.into_iter()
        .filter(|(key, envelope)| read_back.get(*key).copied() != envelope.change.to)
        .map(|(_, envelope)| envelope)
        .collect()
}

/// The record's line for `envelope`, stopped on the row `here`: with it, the
/// column and the config line when `--sync-mode last` could not read a date
/// (FR-SMUGGLR-088).
fn stopped(envelope: &Envelope, here: &Here, settings: &Settings) -> String {
    let change = &envelope.change;
    let column = settings.steering.column(&change.table).unwrap_or_default();
    let why = here
        .steering
        .as_ref()
        .and_then(|here| unread_between(change, here, column))
        .map_or_else(String::new, |why| format!("; {why}"));
    format!(
        "stopped {} {:?}: changed here and in a change from {}{why}",
        change.table, change.key, envelope.node
    )
}

/// A row hash as the record shows it: its first 8 bytes, or "absent".
fn short(hash: Option<[u8; 16]>) -> String {
    hash.map_or_else(|| "absent".to_owned(), |hash| hex(&hash[..8]))
}

/// A table's shape stamp.
pub(crate) fn stamp(table: &Table) -> Stamp {
    let columns: Vec<Column> = table
        .columns
        .iter()
        .enumerate()
        .map(|(i, name)| Column {
            name: name.clone(),
            kind: table.types.get(i).cloned().unwrap_or_default(),
        })
        .collect();
    Stamp::of(&columns)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use rusqlite::Connection;
    use serde_json::{Value as Json, json};
    use smugglr_core::change::{Change, op};
    use smugglr_core::envelope::{Envelope, VERSION};
    use smugglr_core::plan::SyncMode;
    use smugglr_core::row_hash::row_hash;
    use smugglr_core::shape::Stamp;
    use smugglr_core::steering::{Format, Moment, Steering};
    use smugglr_memory::Files;
    use smugglr_place::{HttpSql, Key, LocalFile, Place, Table, Transport};

    use super::{Applied, Local, WHOLE, misread, stamp, stopped};
    use crate::{BACKPRESSURE, Error, K, Settings};

    const SIGN: [u8; 32] = [7; 32];
    const NOW: u64 = 1_000;
    /// 2026-12-29T12:00:00Z, when a look on 2jz-gte is made.
    const NOON: u64 = 1_798_545_600;
    const ID: &str = "'1'";

    static NEXT: AtomicUsize = AtomicUsize::new(0);

    /// A row's `quote()` text: its key, its body and its steering value.
    fn row(body: &str, updated: &str) -> Vec<String> {
        vec![ID.to_owned(), format!("'{body}'"), format!("'{updated}'")]
    }

    fn hash(values: &[String]) -> [u8; 16] {
        let columns: Vec<&str> = values.iter().map(String::as_str).collect();
        row_hash(&columns)
    }

    /// A node whose database holds one row at `row("f", "2026-01-01")`, and has noted
    /// it, under `--sync-mode last` steered by `updated`.
    struct Node {
        place: LocalFile,
        settings: Settings,
        local: Local,
        path: std::path::PathBuf,
    }

    impl Node {
        fn new() -> Result<Self, Box<dyn std::error::Error>> {
            let dir = std::env::temp_dir().join(format!(
                "smugglr-mesh-local-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir_all(&dir)?;
            let path = dir.join("node.db");
            Connection::open(&path)?.execute_batch(
                "CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT, updated TEXT);
                 INSERT INTO notes VALUES ('1', 'f', '2026-01-01');",
            )?;
            let settings = Settings {
                store: Arc::new(Files::new(dir.join("kept"))),
                keys: vec![[1; 32]],
                node: "here".to_owned(),
                port: 0,
                graveyard: 600,
                sync_mode: SyncMode::Last,
                steering: Steering {
                    all: Some("updated".to_owned()),
                    ..Steering::default()
                },
                two_jz_gte: false,
                ignore: Vec::new(),
                k: K,
                backpressure: BACKPRESSURE,
                mesh_wire: 8_000_000,
                stash_max: 64_000_000,
                peers: Vec::new(),
                max_value: u64::MAX,
            };
            let mut place = LocalFile::open(&path)?;
            let local = Local::open(&mut place, &settings, "node", NOW)?;
            Ok(Self {
                place,
                settings,
                local,
                path,
            })
        }

        /// A program on this machine edits the row, and the node finds it.
        fn edit_here(
            &mut self,
            body: &str,
            updated: &str,
        ) -> Result<(), Box<dyn std::error::Error>> {
            self.write_outside(body, updated)?;
            let found =
                self.local
                    .changes(&mut self.place, &self.settings, &SIGN, NOW, u64::MAX, |_| 0)?;
            self.local.keep(&found)?;
            Ok(())
        }

        fn write_outside(&self, body: &str, updated: &str) -> rusqlite::Result<usize> {
            Connection::open(&self.path)?
                .execute("UPDATE notes SET body = ?1, updated = ?2", [body, updated])
        }

        fn signed(&self, from: Option<[u8; 16]>, values: Vec<String>) -> Envelope {
            let to = Some(hash(&values));
            let mut envelope = Envelope {
                v: VERSION,
                node: "peer".to_owned(),
                change: Change {
                    op: op(from, to),
                    table: "notes".to_owned(),
                    key: vec![ID.to_owned()],
                    from,
                    to,
                    values,
                },
                targets: Vec::new(),
                sunset: NOW + 600,
                txn: None,
                key_id: smugglr_multi::key_id(&SIGN),
                stamp: self.local.table("notes").map_or(Stamp([0; 16]), stamp),
                signature: [0; 32],
            };
            envelope.sign(&SIGN);
            envelope
        }

        fn take(&mut self, envelopes: &[Envelope]) -> Result<Applied, Error> {
            self.local
                .apply(&mut self.place, &self.settings, &SIGN, envelopes, NOW)
        }

        fn body(&self) -> rusqlite::Result<String> {
            Connection::open(&self.path)?.query_row("SELECT body FROM notes", [], |row| row.get(0))
        }
    }

    type Tried = Result<(), Box<dyn std::error::Error>>;

    #[test]
    fn a_conflict_kept_under_last_lands_and_its_next_copy_is_a_repeat() -> Tried {
        let mut node = Node::new()?;
        let f = hash(&row("f", "2026-01-01"));
        node.edit_here("mine", "2026-01-02")?;
        let theirs = node.signed(Some(f), row("theirs", "2026-01-03"));

        let applied = node.take(std::slice::from_ref(&theirs))?;
        assert_eq!(applied.wrote, [theirs.signature]);
        assert_eq!(applied.waiting.len(), 0);
        assert_eq!(node.body()?, "theirs");

        let again = node.take(std::slice::from_ref(&theirs))?;
        assert_eq!(again.has, [theirs.signature]);
        assert_eq!(again.wrote.len(), 0);
        Ok(())
    }

    #[test]
    fn a_conflict_not_further_on_leaves_the_row_here() -> Tried {
        let mut node = Node::new()?;
        let f = hash(&row("f", "2026-01-01"));
        node.edit_here("mine", "2026-01-03")?;
        let theirs = node.signed(Some(f), row("theirs", "2026-01-02"));

        let applied = node.take(std::slice::from_ref(&theirs))?;
        assert_eq!(applied.has, [theirs.signature]);
        assert_eq!(applied.wrote.len(), 0);
        assert_eq!(applied.waiting.len(), 0);
        assert_eq!(node.body()?, "mine");
        Ok(())
    }

    #[test]
    fn a_kept_conflict_then_its_next_change_in_one_burst_both_land() -> Tried {
        let mut node = Node::new()?;
        let f = hash(&row("f", "2026-01-01"));
        node.edit_here("mine", "2026-01-02")?;
        let first = node.signed(Some(f), row("first", "2026-01-03"));
        let second = node.signed(first.change.to, row("second", "2026-01-04"));

        let applied = node.take(&[first.clone(), second.clone()])?;
        assert_eq!(applied.wrote, [first.signature, second.signature]);
        assert_eq!(applied.waiting.len(), 0);
        assert_eq!(node.body()?, "second");
        Ok(())
    }

    /// An HTTP-SQL service over a node's database file.
    #[derive(Debug)]
    struct Service(Connection);

    impl Service {
        fn run(&self, statement: &Json) -> rusqlite::Result<Json> {
            let sql = statement["sql"].as_str().unwrap_or_default();
            let params = statement["params"].as_array().cloned().unwrap_or_default();
            let params = params.iter().map(|param| param.as_str());
            let mut prepared = self.0.prepare(sql)?;
            let width = prepared.column_count();
            let rows = prepared
                .query_map(rusqlite::params_from_iter(params), |row| {
                    (0..width)
                        .map(|i| {
                            Ok(match row.get::<_, rusqlite::types::Value>(i)? {
                                rusqlite::types::Value::Integer(n) => json!(n),
                                rusqlite::types::Value::Text(text) => json!(text),
                                _ => Json::Null,
                            })
                        })
                        .collect::<rusqlite::Result<Vec<Json>>>()
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let wrote = if width == 0 { self.0.changes() } else { 0 };
            Ok(json!({"rows": rows, "rowsAffected": wrote}))
        }
    }

    impl Transport for Service {
        fn send(&self, request: &Json) -> Result<(bool, Json), String> {
            let answer = match request["batch"].as_array() {
                Some(batch) => batch
                    .iter()
                    .map(|statement| self.run(statement))
                    .collect::<rusqlite::Result<Vec<Json>>>()
                    .map(|results| json!({ "results": results })),
                None => self.run(request),
            };
            answer
                .map(|answer| (true, answer))
                .map_err(|err| err.to_string())
        }
    }

    /// A node on a service is given changes that build on each other in one
    /// burst, and holds the last of them (#778).
    #[test]
    fn on_a_service_each_change_of_a_burst_to_one_row_lands() -> Tried {
        let mut node = Node::new()?;
        let service = Service(Connection::open(&node.path)?);
        let mut place = HttpSql::through("http://127.0.0.1/node", Box::new(service));
        let first = node.signed(
            Some(hash(&row("f", "2026-01-01"))),
            row("first", "2026-01-02"),
        );
        let second = node.signed(first.change.to, row("second", "2026-01-03"));

        let burst = [first.clone(), second.clone()];
        let applied = node
            .local
            .apply(&mut place, &node.settings, &SIGN, &burst, NOW)?;
        // A row left behind would go out to every peer as this node's edit.
        let look = node
            .local
            .changes(&mut place, &node.settings, &SIGN, NOW, 9, |_| 1)?;
        let sent: Vec<_> = look.found.iter().map(|e| &e.change.values[1]).collect();
        assert_eq!(sent, Vec::<&String>::new());
        assert_eq!(node.body()?, "second");
        assert_eq!(applied.wrote, [first.signature, second.signature]);
        assert_eq!(applied.waiting.len(), 0);
        Ok(())
    }

    #[test]
    fn a_row_that_moved_since_it_was_read_is_held_not_overwritten() -> Tried {
        let mut node = Node::new()?;
        let f = hash(&row("f", "2026-01-01"));
        node.edit_here("mine", "2026-01-02")?;
        let theirs = node.signed(Some(f), row("theirs", "2026-01-03"));
        // The guard the decision read, which a move since then no longer meets.
        let stale = Some(hash(&row("gone", "2026-01-09")));
        let (mut applied, mut moves) = (Applied::default(), Vec::new());
        node.local.write(
            &mut node.place,
            "notes",
            &[(&theirs, stale)],
            &mut applied,
            &mut moves,
        )?;
        assert_eq!(applied.waiting.len(), 1);
        assert_eq!(moves.len(), 0);
        assert_eq!(node.body()?, "mine");
        Ok(())
    }

    /// An edit too large to send is still this node's own: a change made from
    /// the same row is decided against it, and does not wait for ever.
    #[test]
    fn a_change_is_decided_against_an_edit_too_large_to_send() -> Tried {
        for looked in [false, true] {
            let mut node = Node::new()?;
            node.settings.max_value = 20;
            let f = hash(&row("f", "2026-01-01"));
            let theirs = node.signed(Some(f), row("theirs", "2026-01-03"));
            node.write_outside("mine, and too large to be sent", "2026-01-02")?;
            if looked {
                node.local
                    .changes(&mut node.place, &node.settings, &SIGN, NOW, 9, |_| 1)?;
            }
            let applied = node.take(std::slice::from_ref(&theirs))?;
            assert_eq!(applied.waiting.len(), 0);
            assert_eq!(node.body()?, "theirs");
        }
        Ok(())
    }

    /// A late insert of a row edited since and then deleted here is one the
    /// node has moved past, and is not named (#796).
    #[test]
    fn a_late_insert_of_a_row_edited_and_then_deleted_here_is_skipped() -> Tried {
        let mut node = Node::new()?;
        let new = |body: &str| vec!["'2'".to_owned(), format!("'{body}'"), "'2026'".to_owned()];
        let mut insert = node.signed(None, new("one"));
        insert.change.key = vec!["'2'".to_owned()];
        insert.sign(&SIGN);
        let mut edit = node.signed(insert.change.to, new("two"));
        edit.change.key = vec!["'2'".to_owned()];
        edit.sign(&SIGN);
        node.take(&[insert.clone(), edit])?;
        Connection::open(&node.path)?.execute_batch("DELETE FROM notes WHERE id = '2'")?;
        let applied = node.take(std::slice::from_ref(&insert))?;
        assert_eq!(applied.has, [insert.signature]);
        assert_eq!(applied.wrote.len(), 0);
        Ok(())
    }

    #[test]
    fn only_a_keys_last_change_in_a_burst_should_read_back_as_its_to() -> Tried {
        let node = Node::new()?;
        let first = node.signed(None, row("first", "2026-01-02"));
        let second = node.signed(first.change.to, row("second", "2026-01-03"));
        let burst = [(&first, None), (&second, first.change.to)];
        let key = vec![ID.to_owned()];
        let landed = [true, true];

        let settled = HashMap::from([(key.clone(), hash(&row("second", "2026-01-03")))]);
        assert_eq!(misread(&burst, &landed, &settled).len(), 0);

        let other = HashMap::from([(key, hash(&row("other", "2026-01-04")))]);
        let wrong: Vec<[u8; 32]> = misread(&burst, &landed, &other)
            .iter()
            .map(|envelope| envelope.signature)
            .collect();
        assert_eq!(wrong, [second.signature]);
        Ok(())
    }

    /// A date the node cannot read has no order against another: the row
    /// stops here and keeps its copy, on every node that hears the change.
    #[test]
    fn a_conflict_whose_dates_cannot_be_read_stops_and_leaves_the_row_here() -> Tried {
        let mut node = Node::new()?;
        let f = hash(&row("f", "2026-01-01"));
        node.edit_here("mine", "03/04/2026")?;
        let theirs = node.signed(Some(f), row("theirs", "04/03/2026"));
        let applied = node.take(std::slice::from_ref(&theirs))?;
        assert_eq!(applied.decided, [theirs.signature]);
        // The line the record gives it names the column and what to add.
        let here = node
            .local
            .here(&mut node.place, &node.settings, &[&theirs])?;
        let here = here.values().next().ok_or("no row here")?;
        let line = stopped(&theirs, here, &node.settings);
        assert!(
            line.starts_with("stopped notes [\"'1'\"]: changed here"),
            "{line}"
        );
        assert!(line.contains("a value in updated is not a date"), "{line}");
        assert!(line.contains("format = \"%d/%m/%Y\""), "{line}");
        assert_eq!(node.body()?, "mine");
        // With a format the dates say which is later.
        node.settings.steering.format = Some(Format::new("%m/%d/%Y")?);
        let later = node.signed(Some(f), row("later", "12/31/2026"));
        let applied = node.take(std::slice::from_ref(&later))?;
        assert_eq!(applied.wrote, [later.signature]);
        assert_eq!(node.body()?, "later");
        Ok(())
    }

    /// A node's place that counts the reads of its tables.
    struct Counted {
        place: LocalFile,
        reads: usize,
        /// What each read asked for: the rows from a moment on, or `whole`.
        asked: Vec<String>,
        /// Whether it can say what it stands at.
        says: bool,
        /// What another program commits once a table has been read.
        during: Option<(std::path::PathBuf, &'static str)>,
    }

    type Placed<T> = Result<T, smugglr_place::Error>;

    impl Place for Counted {
        fn address(&self) -> &str {
            self.place.address()
        }

        fn version(&mut self) -> Placed<Option<(i64, u64)>> {
            if self.says {
                self.place.version()
            } else {
                Ok(None)
            }
        }

        fn tables(&mut self) -> Placed<Vec<Table>> {
            self.place.tables()
        }

        fn hashes(&mut self, table: &Table) -> Placed<Vec<(Key, [u8; 16])>> {
            self.reads += 1;
            self.asked.push("whole".to_owned());
            let hashes = self.place.hashes(table)?;
            if let Some((path, sql)) = self.during.take() {
                Connection::open(path)
                    .and_then(|other| other.execute_batch(sql))
                    .map_err(|err| smugglr_place::Error::Adapter(err.to_string()))?;
            }
            Ok(hashes)
        }

        fn select(&mut self, sql: &str, params: &[String]) -> Placed<Vec<Vec<String>>> {
            self.place.select(sql, params)
        }

        fn hashes_from(
            &mut self,
            table: &Table,
            columns: &[String],
            from: Moment,
        ) -> Placed<Vec<(Key, [u8; 16], Vec<String>)>> {
            self.asked.push(from.utc());
            self.place.hashes_from(table, columns, from)
        }

        fn rows(&mut self, table: &Table, keys: &[Key]) -> Placed<Vec<Vec<String>>> {
            self.place.rows(table, keys)
        }

        fn write(&mut self, table: &Table, changes: &[Change]) -> Placed<Vec<Key>> {
            self.place.write(table, changes)
        }
    }

    /// One look with room for `budget` changes, kept: the keys it found, and
    /// whether it read the table.
    fn look(
        node: &mut Node,
        place: &mut Counted,
        budget: u64,
    ) -> Result<(Vec<String>, bool), Error> {
        let before = place.reads;
        let look = node
            .local
            .changes(place, &node.settings, &SIGN, NOW, budget, |_| 1)?;
        node.local.keep(&look)?;
        let mut keys: Vec<String> = look.found.iter().map(|e| e.change.key.concat()).collect();
        keys.sort();
        Ok((keys, place.reads > before))
    }

    fn counted(node: &Node) -> Result<Counted, Error> {
        Ok(Counted {
            place: LocalFile::open(&node.path)?,
            reads: 0,
            asked: Vec::new(),
            says: true,
            during: None,
        })
    }

    #[test]
    fn tables_are_read_only_when_something_was_committed_since_the_last_complete_look() -> Tried {
        let mut node = Node::new()?;
        let mut place = counted(&node)?;
        let found = |keys: &[&str]| (keys.iter().map(|&key| key.to_owned()).collect(), true);
        let unread = (Vec::new(), false);
        assert_eq!(look(&mut node, &mut place, 9)?, found(&[]));
        assert_eq!(look(&mut node, &mut place, 9)?, unread);

        // Another program's change, and one it commits while the look runs.
        node.write_outside("mine", "2026-01-02")?;
        place.during = Some((
            node.path.clone(),
            "INSERT INTO notes VALUES ('2', 'late', '2026-01-02')",
        ));
        assert_eq!(look(&mut node, &mut place, 9)?, found(&["'1'"]));
        assert_eq!(look(&mut node, &mut place, 9)?, found(&["'2'"]));
        assert_eq!(look(&mut node, &mut place, 9)?, unread);

        // A row a trigger writes when the node applies a change.
        Connection::open(&node.path)?.execute_batch(
            "CREATE TRIGGER copy AFTER UPDATE ON notes WHEN new.id = '1'
             BEGIN INSERT INTO notes VALUES ('3', new.body, new.updated); END",
        )?;
        assert_eq!(look(&mut node, &mut place, 9)?, found(&[]));
        let mine = hash(&row("mine", "2026-01-02"));
        let theirs = node.signed(Some(mine), row("theirs", "2026-01-03"));
        node.local
            .apply(&mut place, &node.settings, &SIGN, &[theirs], NOW)?;
        assert_eq!(look(&mut node, &mut place, 9)?, found(&["'3'"]));
        assert_eq!(look(&mut node, &mut place, 9)?, unread);
        Ok(())
    }

    #[test]
    fn a_look_not_complete_or_not_kept_is_made_again() -> Tried {
        let mut node = Node::new()?;
        let mut place = counted(&node)?;
        look(&mut node, &mut place, 9)?;
        Connection::open(&node.path)?.execute_batch(
            "INSERT INTO notes VALUES ('2', 'a', '2026-01-02'), ('3', 'b', '2026-01-02')",
        )?;
        // Found, and not kept: the outbox could not take it.
        let lost = node
            .local
            .changes(&mut place, &node.settings, &SIGN, NOW, 9, |_| 1)?;
        assert_eq!(lost.found.len(), 2);
        // Room for one of the two, then for the other.
        assert_eq!(look(&mut node, &mut place, 1)?.0.len(), 1);
        assert_eq!(look(&mut node, &mut place, 1)?.0.len(), 1);
        assert_eq!(look(&mut node, &mut place, 1)?, (Vec::new(), false));
        Ok(())
    }

    /// A change that meets a row edited here a moment ago makes no look read
    /// every row (#790).
    #[test]
    fn on_2jz_gte_a_running_nodes_look_stays_narrow_when_a_change_meets_an_edit() -> Tried {
        let mut node = Node::new()?;
        let mut place = counted(&node)?;
        assert_eq!(look_2jz(&mut node, &mut place, 9)?.1, "whole");
        node.write_outside("mine", "2026-01-02")?;
        let f = hash(&row("f", "2026-01-01"));
        let theirs = node.signed(Some(f), row("theirs", "2026-01-03"));
        node.local
            .apply(&mut place, &node.settings, &SIGN, &[theirs], NOW)?;
        let asked = look_2jz(&mut node, &mut place, 9)?.1;
        assert_eq!(asked, "2025-12-31T23:50:00.000Z");
        Ok(())
    }

    #[test]
    fn a_place_that_cannot_say_whether_it_changed_is_read_at_every_look() -> Tried {
        let mut node = Node::new()?;
        let mut place = counted(&node)?;
        place.says = false;
        for _ in 0..3 {
            assert_eq!(look(&mut node, &mut place, 9)?, (Vec::new(), true));
        }
        Ok(())
    }

    /// A look on 2jz-gte with room for `budget` changes, kept: the keys it
    /// found, and what it asked the table for.
    fn look_2jz(
        node: &mut Node,
        place: &mut Counted,
        budget: u64,
    ) -> Result<(String, String), Error> {
        look_2jz_at(node, place, budget, NOON)
    }

    /// [`look_2jz`] when the machine's clock says `now`.
    fn look_2jz_at(
        node: &mut Node,
        place: &mut Counted,
        budget: u64,
        now: u64,
    ) -> Result<(String, String), Error> {
        node.settings.two_jz_gte = true;
        place.asked.clear();
        let look = node
            .local
            .changes(place, &node.settings, &SIGN, now, budget, |_| 1)?;
        node.local.keep(&look)?;
        let mut keys: Vec<String> = look.found.iter().map(|e| e.change.key.concat()).collect();
        keys.sort();
        Ok((keys.concat(), place.asked.join(", ")))
    }

    #[test]
    fn on_2jz_gte_only_the_rows_from_ten_minutes_before_the_furthest_are_asked_for() -> Tried {
        let mut node = Node::new()?;
        let mut place = counted(&node)?;
        let other = Connection::open(&node.path)?;
        let mut after = |node: &mut Node, sql: &str| -> Result<(String, String), Error> {
            other
                .execute_batch(sql)
                .map_err(|err| Error::Shape(err.to_string()))?;
            look_2jz(node, &mut place, 9)
        };
        let said = |keys: &str, asked: &str| (keys.to_owned(), asked.to_owned());
        assert_eq!(after(&mut node, "")?, said("", "whole"));
        assert_eq!(
            after(
                &mut node,
                "INSERT INTO notes VALUES ('2', '', '2026-12-29 11:00:00')"
            )?,
            said("'2'", "2025-12-31T23:50:00.000Z")
        );
        assert_eq!(after(&mut node, "")?, said("", ""));
        // Stamped eight minutes before the furthest, eleven, and later than
        // now, which moves nothing; and a row removed. The one too late and
        // the one gone hide each other in the count until all is read.
        let sql = "INSERT INTO notes VALUES ('3', '', '2026-12-29 10:52:00'),
                     ('4', '', '2026-12-29 10:49:00'), ('5', '', '2099-01-01');
                   DELETE FROM notes WHERE id = '1'";
        let from = "2026-12-29T10:50:00.000Z";
        assert_eq!(after(&mut node, sql)?, said("'3''5'", from));
        assert_eq!(
            after(
                &mut node,
                "INSERT INTO notes VALUES ('6', '', '2026-12-29 12:00:00')"
            )?,
            said("'6'", from)
        );
        // A row with no value has the table read whole until it has one.
        let from = "2026-12-29T11:50:00.000Z";
        assert_eq!(
            after(&mut node, "INSERT INTO notes VALUES ('7', '', NULL)")?,
            said("'1''4''7'", &format!("{from}, whole"))
        );
        let sql = "UPDATE notes SET updated = '2026-12-29 11:59:00' WHERE id = '7'";
        assert_eq!(after(&mut node, sql)?, said("'7'", "whole"));
        let sql = "INSERT INTO notes VALUES ('8', '', '2026-12-29 11:58:00')";
        assert_eq!(after(&mut node, sql)?, said("'8'", from));
        // A row removed is found at once, by the count.
        let sql = "DELETE FROM notes WHERE id = '3'";
        assert_eq!(
            after(&mut node, sql)?,
            said("'3'", &format!("{from}, whole"))
        );
        // A row changed and its date not is found once ten minutes have
        // passed, though nothing was written since; and then all is quiet.
        let sql = "UPDATE notes SET body = 'new' WHERE id = '2'";
        assert_eq!(after(&mut node, sql)?, said("", from));
        assert_eq!(after(&mut node, "")?, said("", ""));
        let later = NOON + WHOLE;
        let found = look_2jz_at(&mut node, &mut place, 9, later)?;
        assert_eq!(found, said("'2'", "whole"));
        let found = look_2jz_at(&mut node, &mut place, 9, later + WHOLE)?;
        assert_eq!(found, said("", ""));
        Ok(())
    }

    #[test]
    fn on_2jz_gte_a_clock_set_back_hides_no_row() -> Tried {
        let mut node = Node::new()?;
        let mut place = counted(&node)?;
        let other = Connection::open(&node.path)?;
        let add = "INSERT INTO notes VALUES (?1, '', ?2)";
        other.execute(add, ["2", "2026-12-29 13:00:00"])?;
        let fast = NOON + 3_600;
        look_2jz_at(&mut node, &mut place, 9, fast)?;
        // Set right, an hour back: the table is read whole, and once more for
        // the time since it last was, and then from what those read.
        for (id, at, asked) in [
            ("3", "2026-12-29 12:00:00", "whole"),
            ("4", "2026-12-29 12:00:00", "whole"),
            ("5", "2026-12-29 12:00:00", "2026-12-29T11:50:00.000Z"),
        ] {
            other.execute(add, [id, at])?;
            let found = look_2jz(&mut node, &mut place, 9)?;
            assert_eq!(found, (format!("'{id}'"), asked.to_owned()));
        }
        Ok(())
    }

    #[test]
    fn on_2jz_gte_a_look_not_complete_moves_nothing_and_its_rows_are_asked_for_again() -> Tried {
        let mut node = Node::new()?;
        let mut place = counted(&node)?;
        look_2jz(&mut node, &mut place, 9)?;
        Connection::open(&node.path)?.execute_batch(
            "INSERT INTO notes VALUES ('2', '', '2026-12-29 11:00:00'),
               ('3', '', '2026-12-29 08:00:00')",
        )?;
        let first = look_2jz(&mut node, &mut place, 1)?;
        let second = look_2jz(&mut node, &mut place, 1)?;
        assert_eq!([first.0, second.0].concat().len(), "'2''3'".len());
        assert_eq!(first.1, second.1);
        Ok(())
    }

    /// The tables a direct sync on 2jz-gte reads whole (FR-SMUGGLR-087).
    #[test]
    fn on_2jz_gte_a_table_with_nothing_to_read_from_is_read_whole_and_named_once() -> Tried {
        let steered = |column: &str, format: Option<Format>| Steering {
            all: Some(column.to_owned()),
            format,
            ..Steering::default()
        };
        for (steering, sql) in [
            (steered("updated", None), "UPDATE notes SET updated = NULL"),
            (
                steered("updated", None),
                "UPDATE notes SET updated = 'soon'",
            ),
            (
                steered("updated", None),
                "UPDATE notes SET updated = 2461401.125",
            ),
            (steered("updated", Some(Format::new("%Y-%m-%d")?)), ""),
            (
                steered("id", None),
                "UPDATE notes SET id = '019b5d1c-2a40-7abc-9def-0123456789ab'",
            ),
            (Steering::default(), ""),
        ] {
            let mut node = Node::new()?;
            node.settings.steering = steering;
            let mut place = counted(&node)?;
            let other = Connection::open(&node.path)?;
            other.execute_batch(sql)?;
            for body in ["a", "b"] {
                other.execute("UPDATE notes SET body = ?1", [body])?;
                assert_eq!(look_2jz(&mut node, &mut place, 9)?.1, "whole", "{sql}");
                assert_eq!(node.local.whole.len(), 1, "{sql}");
            }
        }
        Ok(())
    }
}
