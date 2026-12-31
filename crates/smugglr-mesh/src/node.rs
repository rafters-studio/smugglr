//! One node: finds its own changes and sends them, paced; applies the
//! changes it hears in batches, acknowledges and echoes them; and resends
//! its own until every peer has them or their sunset passes.
//!
//! Broadcast finds peers and unicast talks to them (FR-SMUGGLR-078 rev
//! 19): a node announces itself by broadcast, and to the addresses in its
//! peers setting, when it starts and every [`ANNOUNCE`]; a node that hears
//! a peer for the first time announces itself back to it. A change's first
//! send, the maker's resends and every acknowledgement go unicast to each
//! peer's last-seen address (the source of its datagrams, never its name),
//! because a link retries a unicast frame and does not retry a broadcast
//! one; echoes are broadcast. A peer on this same machine and port shares
//! the node's socket group, where a unicast reaches only one socket, so it
//! is sent to by broadcast.
//!
//! A reader thread drains the socket into memory as datagrams arrive, so a
//! long look at the database or a large batch never leaves the socket's
//! buffer to overflow. Everything a node sends is paced: first sends are
//! held to a window that starts small, grows with each change a peer
//! acknowledges and halves only on congestion, a full send buffer or
//! acknowledgements slowing, never for a lost broadcast (RFC 8085), and
//! each tick sends at most [`PER_TICK`] datagrams, resends and echoes
//! first.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::net::{IpAddr, SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use chacha20poly1305::aead::OsRng;
use chacha20poly1305::aead::rand_core::RngCore;
use smugglr_core::envelope::Envelope;
use smugglr_core::hex::{hex, unhex};
use smugglr_core::record::{self, PAST_SUNSET, REFUSED, Record};
use smugglr_core::row_hash::row_hash;
use smugglr_place::Place;
use socket2::{Domain, Protocol, Socket, Type};

use crate::catch_up::{
    ACCEPT_AGAIN, GIVE_UP, Giving, HELD_BACK, MOST_FAILED, NO_OFFER, Taking, WANT_AGAIN,
};
use crate::local::{Local, limit, refuse};
use crate::named::{keep_resolved, literal, resolve_now};
use crate::outbox::{Acked, Outbox, Timing};
use crate::parts::{Piece, Receiving, Sending};
use crate::wazzup::{ASK_AGAIN, Asked, Asking, Settled, named_line, settle};
use crate::wire::{
    ACKS, DATAGRAM, Id, Line, Message, Range, RowNow, decode, encode, open, seal, sealed_len,
};
use crate::{CHUNK, Error, Settings, sealing, signing};

/// How long a node waits for a datagram before it looks at its clocks.
const TICK: Duration = Duration::from_millis(100);

/// The shortest wait between two looks for its own changes; a look that
/// took long waits twice as long as it took.
const SCAN: Duration = Duration::from_millis(500);

/// The most datagrams a node sends in one tick.
const PER_TICK: usize = 2_000;

/// The window a node's first sends start from.
const FIRST_WINDOW: f64 = 32.0;

/// The largest window. A larger one queues more first copies at a busy
/// peer, and a resend waits behind them all: past about 1,000, a lost copy
/// takes longer than a second to repair.
const LARGEST: f64 = 1_000.0;

/// How often a node announces itself again, so a peer that missed it, or
/// started since, learns its address.
const ANNOUNCE: Duration = Duration::from_secs(10);

/// A peer heard within this long is awake: three of its announcements.
const HEARD_WITHIN: Duration = Duration::from_secs(30);

/// A peer that owes acknowledgements and has given none for this long is
/// named in the record.
const SILENCE: Duration = Duration::from_secs(5 * 60);

/// How often the record names a peer while its silence lasts.
const SAY_SILENCE: Duration = Duration::from_secs(10 * 60);

/// How long a node that has just started listens for its name being taken,
/// before it joins.
const JOIN: Duration = Duration::from_secs(1);

/// How often a starting node says its wazzup, so one lost copy costs nothing.
const WAZZUP_EVERY: Duration = Duration::from_millis(300);

/// How often a node notes that it is running.
const NOTE_RAN: Duration = Duration::from_secs(1);

/// The id of the wazzups a node says while it listens for its name being
/// taken, which ask after nothing else.
const NAME_ONLY: u64 = 0;

/// How often at most the record names resends, or datagrams that did not
/// open.
const SAY_EVERY: Duration = Duration::from_secs(60);

/// How often the outbox and what the node has heard are tidied.
const TIDY: Duration = Duration::from_secs(1);

/// Bytes kept free under the backpressure line for the outbox's index.
const INDEX_ROOM: u64 = 1_024;

/// The most applied changes waiting for their echo.
const ECHOES: usize = 20_000;

/// The most echoes a tick sends.
const ECHOES_PER_TICK: usize = 200;

/// The resends a tick may send when the node has nothing left to send
/// first.
const IDLE_RESENDS: usize = 100;

/// The resends a tick may send when its window is held by changes waiting
/// on repair.
const BLOCKED_RESENDS: usize = 10;

/// How often the counts behind the resend quarter halve, so it is the
/// quarter of what the node has sent lately.
const COUNTED: Duration = Duration::from_secs(60);

/// Why the window halves when a send finds the send buffer full.
const FULL: &str = "the send buffer is full";

/// A round trip shorter than this is never acknowledgements slowing.
const SLOWING: Duration = Duration::from_millis(250);

/// The receive buffer a node asks its system for.
const RECEIVE_BUFFER: usize = 8 << 20;

/// Replays the change the node's dropped log holds under `change`, its
/// change hash as hex (FR-SMUGGLR-076): re-sends it with a fresh sunset,
/// overriding its drop, decides it on the node's own database through the
/// one decision path, prints what came of it, and returns whether it was
/// decided: `false` when it waits for its `from`, and so stays in the log.
///
/// # Errors
/// [`Error::NotDropped`] when the dropped log holds no such change; when the
/// node holds no key; or when its place or what smugglr keeps for it cannot
/// be read or written.
pub fn replay(place: &mut dyn Place, settings: &Settings, change: &str) -> Result<bool, Error> {
    let newest = settings.keys.last().ok_or(Error::NoKey)?;
    let not_dropped = || Error::NotDropped(change.to_owned());
    let hash: [u8; 32] = unhex(change)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(not_dropped)?;
    let folder = folder(place);
    let mut local = Local::open(place, settings, &folder, now())?;
    let applied = local
        .replay_dropped(place, settings, &signing(newest), &hash, now())?
        .ok_or_else(not_dropped)?;
    if !applied.waiting.is_empty() {
        println!("smugglr mesh: change {change} waits for its from; it stays in the dropped log");
        return Ok(false);
    }
    println!("smugglr mesh: replayed change {change}");
    Ok(true)
}

/// Where smugglr keeps what the node whose database is `place` needs.
fn folder(place: &dyn Place) -> String {
    format!("mesh/{}", hex(&row_hash(&["mesh", place.address()])))
}

/// Tells the mesh that `node` is gone for good: peers stop owing it changes.
/// Said a few times, since a datagram can be lost and a peer's first hearing
/// passes it on.
///
/// # Errors
/// When the mesh holds no key, or no socket can be opened to say it from.
pub fn remove(settings: &Settings, node: &str) -> Result<(), Error> {
    let key = settings.keys.last().ok_or(Error::NoKey)?;
    let socket = UdpSocket::bind("0.0.0.0:0")?;
    socket.set_broadcast(true)?;
    let datagram = seal(
        &Message::Remove {
            sender: "smugglr mesh remove".to_owned(),
            node: node.to_owned(),
        },
        &sealing(key),
    );
    let mut to = vec![
        SocketAddr::from(([255, 255, 255, 255], settings.port)),
        SocketAddr::from(([127, 0, 0, 1], settings.port)),
    ];
    to.extend(resolve_now(&settings.peers));
    for _ in 0..3 {
        for to in &to {
            // A network that carries no broadcast refuses that send, and the
            // peers named here are told anyway.
            let _ = socket.send_to(&datagram, to);
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Ok(())
}

/// Runs the node whose database is `place` until `stop` is set.
///
/// # Errors
/// When the node holds no key, its socket cannot be opened, or its place or
/// what smugglr keeps for it cannot be read or written.
pub fn run(place: &mut dyn Place, settings: &Settings, stop: &AtomicBool) -> Result<(), Error> {
    let named = Arc::new(Mutex::new(literal(&settings.peers)));
    let mut node = Node::new(place, settings, named.clone())?;
    let reader = node.socket.try_clone()?;
    let (tx, rx) = mpsc::channel();
    let reading = AtomicBool::new(true);
    let resolving = start_resolving(settings, named);
    let mut ended = Ok(());
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut buffer = vec![0; 65_536];
            while reading.load(Ordering::Relaxed) {
                if let Ok((len, from)) = reader.recv_from(&mut buffer)
                    && tx.send((buffer[..len].to_vec(), from)).is_err()
                {
                    break;
                }
            }
        });
        while !stop.load(Ordering::Relaxed) {
            // A busy database or a datagram that could not go out is a
            // moment's trouble: the node says so and goes on. A look that
            // failed kept nothing, so its rows are found again, and a change
            // that did not go out is resent.
            match node.turn(place, &rx) {
                Ok(()) => {}
                Err(err @ (Error::NameTaken(_) | Error::NameClash(_))) => {
                    ended = Err(err);
                    break;
                }
                Err(err) => eprintln!("smugglr mesh: {err}"),
            }
        }
        reading.store(false, Ordering::Relaxed);
        resolving.store(false, Ordering::Relaxed);
    });
    ended
}

/// A UDP socket on `port` that several nodes on one machine can share, and
/// that may broadcast.
fn bind(port: u16) -> std::io::Result<UdpSocket> {
    let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    socket.set_reuse_address(true)?;
    #[cfg(unix)]
    socket.set_reuse_port(true)?;
    socket.set_broadcast(true)?;
    // The largest receive buffer the system allows, up to RECEIVE_BUFFER;
    // a system that refuses one too large keeps its default.
    let mut size = RECEIVE_BUFFER;
    while size >= 1 << 20 && socket.set_recv_buffer_size(size).is_err() {
        size /= 2;
    }
    socket.bind(&SocketAddr::from(([0, 0, 0, 0], port)).into())?;
    let socket: UdpSocket = socket.into();
    socket.set_read_timeout(Some(TICK))?;
    Ok(socket)
}

/// Starts keeping the peers setting's names resolved in `named`, until the
/// flag it gives turns false.
fn start_resolving(settings: &Settings, named: Arc<Mutex<Vec<SocketAddr>>>) -> Arc<AtomicBool> {
    let resolving = Arc::new(AtomicBool::new(true));
    if !settings.peers.is_empty() {
        keep_resolved(settings.peers.clone(), named, resolving.clone(), ANNOUNCE);
    }
    resolving
}

/// Whether this node comes back past the sunset; it says so, and how to catch
/// up.
fn say_if_past_sunset(settings: &Settings, ran: &str, place: &str) -> Result<bool, Error> {
    let Some(away) = away(settings, ran)? else {
        return Ok(false);
    };
    println!("{}", catch_up(away, settings, place));
    Ok(true)
}

/// The node's outbox, owing nothing to a node taken off the mesh, and what it
/// holds to each of `peers`: each segment keeps the targets it was written
/// with.
fn open_outbox(
    settings: &Settings,
    folder: &str,
    removed: &BTreeSet<String>,
    peers: &BTreeSet<String>,
) -> Result<Outbox, Error> {
    let mut outbox = Outbox::open(settings.store.clone(), &format!("{folder}/outbox"), now())?;
    for node in removed {
        outbox.remove_target(node);
    }
    for peer in peers {
        outbox.heard(peer);
    }
    Ok(outbox)
}

/// When the node last ran, in seconds since the epoch; 0 when it never has.
fn last_ran(settings: &Settings, ran: &str) -> Result<u64, Error> {
    Ok(settings
        .store
        .read(ran)?
        .and_then(|text| text.trim().parse().ok())
        .unwrap_or_default())
}

/// A line for each row a stash from `peer` left as it is here, though its
/// copy differs, as `record` has it.
fn left_as_they_are(record: &Record, peer: &str) -> Vec<String> {
    let stopped = record
        .tables
        .iter()
        .filter_map(|(name, table)| match table {
            record::Table::Stopped { rows, .. } => Some(rows.iter().map(move |key| (name, &key.0))),
            _ => None,
        });
    let stopped = stopped.flatten().map(|(name, key)| {
        format!(
            "smugglr mesh: stopped {name} {key:?}: changed here and in the stash from {peer}, \
             each on its own"
        )
    });
    let dropped = record.dropped.iter().map(|dropped| {
        format!(
            "smugglr mesh: dropped a change to {} {:?} in the stash from {peer}: {}",
            dropped.table,
            dropped.key.0,
            dropped.reason.words()
        )
    });
    stopped.chain(dropped).collect()
}

/// Whether nothing of a stash was taken, as `record` has it: its tables have
/// another shape, or it was refused whole.
fn refused(record: &Record) -> bool {
    record.shape.is_some()
        || record.tables.values().any(|table| {
            matches!(table, record::Table::Stopped { why, .. }
                if [REFUSED, PAST_SUNSET].contains(&&**why))
        })
}

/// The nodes a person has taken off the mesh.
fn removed_nodes(settings: &Settings, file: &str) -> Result<BTreeSet<String>, Error> {
    Ok(settings
        .store
        .read(file)?
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or_default())
}

/// The peers the node had heard when it last ran, each with its last address,
/// less those a person has taken off the mesh.
fn known_peers(
    settings: &Settings,
    file: &str,
    removed: &BTreeSet<String>,
) -> Result<HashMap<String, SocketAddr>, Error> {
    let mut known: HashMap<String, SocketAddr> = settings
        .store
        .read(file)?
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or_default();
    known.retain(|peer, _| !removed.contains(peer) && *peer != settings.node);
    Ok(known)
}

/// What a node is doing about stashes.
#[derive(Debug, Default)]
struct Stashes {
    /// It needs one, and when it last said so.
    wants: bool,
    /// It needs one because it came back from past the sunset.
    away: bool,
    said_wanted: Option<Instant>,
    /// The offer it took up and when, until the stash is ready.
    accepted: Option<(String, u64, Instant)>,
    said_accept: Option<Instant>,
    /// Stashes in a row that arrived and were not taken.
    failed: u32,
    said_too_large: bool,
    /// When it began asking.
    asking_since: Option<Instant>,
    /// What it offered each peer, and when.
    offered: HashMap<String, (u64, Instant)>,
    /// The stashes peers took up, to make where the database can be read.
    to_give: Vec<(String, u64)>,
    giving: Vec<Giving>,
    taking: Option<Taking>,
}

impl Stashes {
    /// A stash is expected: changes arriving now must wait for it.
    fn on_its_way(&self) -> bool {
        self.wants || self.taking.is_some()
    }
}

/// One part of a peer's wazzup, to answer.
#[derive(Debug)]
struct Wazzup {
    peer: String,
    start: u64,
    id: u64,
    n: u64,
    count: u64,
    lines: Vec<Line>,
}

/// A peer's answer to a part of this node's wazzup.
#[derive(Debug)]
struct Answer {
    peer: String,
    id: u64,
    n: u64,
    too_much: bool,
    rows: Vec<RowNow>,
}

/// Whether the record should name a peer silent for `quiet`, last named
/// `said` ago.
fn silence_due(quiet: Duration, said: Option<Duration>) -> bool {
    quiet >= SILENCE && said.is_none_or(|said| said >= SAY_SILENCE)
}

/// The record's line for a silent peer. `heard` is how long ago it last sent
/// anything: a peer still heard is holding changes, one not heard is away.
fn silence_line(peer: &str, quiet: Duration, count: usize, heard: Option<Duration>) -> String {
    let changes = if count == 1 { "change" } else { "changes" };
    let heard = heard.map_or_else(
        || "not heard since this node started".to_owned(),
        |heard| format!("last heard {} ago", span(heard.as_secs())),
    );
    format!(
        "smugglr mesh: {peer} has acknowledged nothing for {}; {count} {changes} owed to it, {heard}",
        span(quiet.as_secs())
    )
}

/// A change this node has heard.
#[derive(Debug)]
struct Heard {
    /// The node has the change: applied, or already at it.
    has: bool,
    /// Copies heard since the node had it.
    copies: u32,
    sunset: u64,
}

/// How many first sends may be unacknowledged at once (RFC 8085).
#[derive(Debug)]
struct Window {
    size: f64,
    threshold: f64,
    cut: Option<Instant>,
}

impl Window {
    fn new() -> Self {
        Self {
            size: FIRST_WINDOW,
            threshold: LARGEST,
            cut: None,
        }
    }

    /// A first acknowledgement of one change: the window grows.
    fn acked(&mut self) {
        self.size += if self.size < self.threshold {
            1.0
        } else {
            1.0 / self.size
        };
        self.size = self.size.min(LARGEST);
    }

    /// Congestion, `why`: a full send buffer or acknowledgements slowing.
    /// The window halves, at most once a second, and the record says so. A
    /// lost broadcast never shrinks it (FR-SMUGGLR-078 rev 17).
    fn congested(&mut self, why: &str) {
        if self
            .cut
            .is_none_or(|at| at.elapsed() >= Duration::from_secs(1))
        {
            self.threshold = (self.size / 2.0).max(4.0);
            self.size = self.threshold;
            self.cut = Some(Instant::now());
            println!(
                "smugglr mesh: send window halved to {}: {why}",
                self.whole()
            );
        }
    }

    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "the window is between 4 and LARGEST"
    )]
    fn whole(&self) -> usize {
        self.size as usize
    }
}

struct Node<'a> {
    settings: &'a Settings,
    socket: UdpSocket,
    /// Where the node sends: the broadcast address on its port.
    to: SocketAddr,
    /// The sealing keys it opens with, newest first; it seals with the first.
    seal: Vec<[u8; 32]>,
    /// The signing keys it accepts, newest first; it signs with the first.
    sign: Vec<[u8; 32]>,
    local: Local,
    outbox: Outbox,
    /// Its own changes it sends in parts.
    sending: Sending,
    /// The changes it assembles from their parts.
    receiving: Receiving,
    /// The nodes it has heard, now or before it was started again, less those
    /// taken off the mesh: each is owed its changes, asleep or not.
    peers: BTreeSet<String>,
    /// Where it keeps them, with their addresses, and whether they have
    /// changed since.
    peers_file: String,
    peers_unsaved: bool,
    /// How each peer has been acknowledging this node's changes.
    timing: HashMap<String, Timing>,
    /// Datagrams sent lately, and of them resends.
    sent: std::cell::Cell<u64>,
    resent: std::cell::Cell<u64>,
    counted: Instant,
    /// Each peer's address, as its last datagram came from.
    addresses: HashMap<String, SocketAddr>,
    /// When each peer was last heard, by anything it sent.
    heard_at: HashMap<String, Instant>,
    /// The random number made at this start, which tells this node from
    /// another of its name.
    start: u64,
    /// Until when it only listens for its name being taken.
    joining_until: Instant,
    said_wazzup: Option<Instant>,
    /// What arrived while it listened, to apply once it joins.
    arrived_joining: Vec<(String, Envelope)>,
    /// When it last ran before this start, in seconds since the epoch.
    since: u64,
    /// The wazzups under way, and the id of the last one begun.
    asking: Vec<Asking>,
    last_ask: u64,
    /// It still owes its first wazzup. A node back past the sunset does not
    /// ask: its changes are dead (toy X), and it catches up by stash first.
    ask_on_joining: bool,
    /// Parts of peers' wazzups to answer, and answers to its own, to take in
    /// where the database can be read.
    wazzups: Vec<Wazzup>,
    answers: Vec<Answer>,
    /// The wazzup each peer last woke this node's resends with: its start,
    /// since ids begin again at each start, and its id.
    woken_by: HashMap<String, (u64, u64)>,
    noted_ran: Option<Instant>,
    /// Where the database is, to read its size.
    place_address: String,
    /// The stashes this node wants, is giving and is taking.
    stashes: Stashes,
    /// The peers that have said too much, each named once.
    told_too_much: BTreeSet<String>,
    /// The nodes a person has taken off the mesh.
    removed: BTreeSet<String>,
    removed_file: String,
    /// Why this node must stop: its name belongs to another.
    clash: Option<Error>,
    /// What the peers setting's names resolve to now.
    named: Arc<Mutex<Vec<SocketAddr>>>,
    /// Each peer the record has named as silent: since when, and when it
    /// last said so.
    silent: HashMap<String, (Instant, Instant)>,
    /// Which sealing key opened each peer's last datagram.
    keys: HashMap<String, usize>,
    /// This machine's addresses, as the node's own broadcasts come from.
    own: BTreeSet<IpAddr>,
    heard: HashMap<[u8; 32], Heard>,
    /// Changes that wait for their `from` to appear.
    waiting: Vec<Envelope>,
    /// Applied changes due an echo, in the order they are due.
    echoes: VecDeque<(Instant, Envelope)>,
    window: Window,
    scanned: Option<Instant>,
    scan_took: Duration,
    /// The last look stopped at the backpressure line.
    scan_full: bool,
    /// Changes heard this turn only as a resend.
    lost: usize,
    /// When the node last announced itself.
    announced: Option<Instant>,
    /// Where it keeps when it last ran.
    ran: String,
    /// Changes resent since the record last said so.
    resent_unsaid: usize,
    said_resent: Option<Instant>,
    /// Datagrams that opened under no key held, since the record last said.
    unopened: usize,
    said_unopened: Option<Instant>,
    tidied: Instant,
}

impl<'a> Node<'a> {
    /// The node whose database is `place`, its socket open and nothing sent,
    /// with what smugglr keeps for it.
    #[allow(clippy::too_many_lines)] // Most of it is the one list of a node's fields.
    fn new(
        place: &mut dyn Place,
        settings: &'a Settings,
        named: Arc<Mutex<Vec<SocketAddr>>>,
    ) -> Result<Self, Error> {
        // The newest key signs and seals; the one before it is still accepted.
        let held = &settings.keys[settings.keys.len().saturating_sub(2)..];
        if held.is_empty() {
            return Err(Error::NoKey);
        }
        let socket = bind(settings.port)?;
        let folder = folder(place);
        let ran = format!("{folder}/ran");
        let since = last_ran(settings, &ran)?;
        let past_sunset = say_if_past_sunset(settings, &ran, place.address())?;
        let removed_file = format!("{folder}/removed.json");
        let removed = removed_nodes(settings, &removed_file)?;
        let local = Local::open(place, settings, &folder, now())?;
        let peers_file = format!("{folder}/peers.json");
        let addresses = known_peers(settings, &peers_file, &removed)?;
        let peers = addresses.keys().cloned().collect();
        let outbox = open_outbox(settings, &folder, &removed, &peers)?;
        Ok(Self {
            settings,
            socket,
            to: SocketAddr::from(([255, 255, 255, 255], settings.port)),
            seal: held.iter().rev().map(sealing).collect(),
            sign: held.iter().rev().map(signing).collect(),
            local,
            outbox,
            sending: Sending::default(),
            receiving: Receiving::new(limit(place, settings).0),
            peers,
            peers_file,
            peers_unsaved: false,
            timing: HashMap::new(),
            sent: std::cell::Cell::new(0),
            resent: std::cell::Cell::new(0),
            counted: Instant::now(),
            addresses,
            heard_at: HashMap::new(),
            start: OsRng.next_u64(),
            joining_until: Instant::now() + JOIN,
            said_wazzup: None,
            arrived_joining: Vec::new(),
            since,
            asking: Vec::new(),
            last_ask: 0,
            ask_on_joining: !past_sunset,
            wazzups: Vec::new(),
            answers: Vec::new(),
            woken_by: HashMap::new(),
            noted_ran: None,
            place_address: place.address().to_owned(),
            stashes: Stashes {
                wants: past_sunset,
                away: past_sunset,
                ..Stashes::default()
            },
            told_too_much: BTreeSet::new(),
            removed,
            removed_file,
            clash: None,
            named,
            silent: HashMap::new(),
            keys: HashMap::new(),
            own: own_address(settings.port).into_iter().collect(),
            heard: HashMap::new(),
            waiting: Vec::new(),
            echoes: VecDeque::new(),
            window: Window::new(),
            scanned: None,
            scan_took: Duration::ZERO,
            scan_full: false,
            lost: 0,
            announced: None,
            ran,
            resent_unsaid: 0,
            said_resent: None,
            unopened: 0,
            said_unopened: None,
            tidied: Instant::now(),
        })
    }
}

impl Node<'_> {
    /// Takes in what has arrived, up to a batch, applies it, looks for its
    /// own changes when a look is due, and sends what is due.
    fn turn(
        &mut self,
        place: &mut dyn Place,
        rx: &Receiver<(Vec<u8>, SocketAddr)>,
    ) -> Result<(), Error> {
        let mut batch: Vec<(String, Envelope)> = Vec::new();
        let mut first = match rx.recv_timeout(TICK) {
            Ok(datagram) => Some(datagram),
            Err(RecvTimeoutError::Timeout) => None,
            Err(RecvTimeoutError::Disconnected) => return Ok(()),
        };
        while let Some((datagram, from)) = first.take().or_else(|| rx.try_recv().ok()) {
            match open(&datagram, &self.seal) {
                Some((message, key)) => {
                    // A peer is spoken to in the key it speaks, so a peer
                    // that holds only the previous key still hears this one.
                    if message.sender() != self.settings.node {
                        self.keys.insert(message.sender().to_owned(), key);
                    }
                    self.hear(message, from, &mut batch);
                }
                None => self.unopened += 1,
            }
            if batch.len() >= CHUNK {
                break;
            }
        }
        if let Some(clash) = self.clash.take() {
            return Err(clash);
        }
        if Instant::now() < self.joining_until {
            // Nothing is applied or sent until the name proves free. What
            // arrived now waits for that: dropped, its maker would resend it
            // only on the slow interval for a peer it has not heard answer.
            self.arrived_joining.append(&mut batch);
            self.say_wazzup();
            return Ok(());
        }
        // Before a change is owed or let go: a peer not kept here would never
        // be owed what is written after the node is next started.
        if self.peers_unsaved {
            let peers = serde_json::json!(self.addresses).to_string();
            self.settings.store.replace(&self.peers_file, &peers)?;
            self.peers_unsaved = false;
        }
        batch.append(&mut self.arrived_joining);
        if self.stashes.on_its_way() {
            // The stash is older than these: applied now, they would be
            // overwritten by it, or a row they delete brought back. They go
            // over the stash once it is in, and are not acknowledged till then.
            self.arrived_joining = batch;
            let over = self.arrived_joining.len().saturating_sub(HELD_BACK);
            self.arrived_joining.drain(..over);
        } else if !batch.is_empty() {
            self.apply(place, batch)?;
        }
        self.joined(place)?;
        for (maker, ack) in self.receiving.acks(&self.settings.node) {
            // A lost acknowledgement of parts is covered by the maker's
            // resend and the next acknowledgement's missing parts.
            let _ = self.send(&ack, self.address(&maker));
        }
        if self.lost > 0 {
            println!(
                "smugglr mesh: {} arrived only as a resend; the first copy was lost",
                if self.lost == 1 {
                    "1 change".to_owned()
                } else {
                    format!("{} changes", self.lost)
                }
            );
            self.lost = 0;
        }
        if self.noted_ran.is_none_or(|at| at.elapsed() >= NOTE_RAN) {
            // When the node last ran, for the next start to know how long it
            // was away. Noted this often because a node that thinks it was
            // inside the sunset asks for no stash, and what it missed stays
            // different without a word; a write that fails only costs that.
            self.noted_ran = Some(Instant::now());
            let _ = self.settings.store.replace(&self.ran, &now().to_string());
        }
        if self.outbox.settled() {
            // Room in the outbox as soon as acknowledgements make it.
            self.outbox.prune(now())?;
        }
        // Not while a stash is expected: a row changed while away must still
        // read as changed when the stash is taken, or it is overwritten.
        if !self.stashes.on_its_way() {
            self.look(place)?;
        }
        self.send_due()?;
        if self.unopened > 0
            && self
                .said_unopened
                .is_none_or(|at| at.elapsed() >= SAY_EVERY)
        {
            // Another mesh on the port, or a peer holding another key.
            println!(
                "smugglr mesh: {} on port {} did not open under a key this node holds",
                if self.unopened == 1 {
                    "1 datagram".to_owned()
                } else {
                    format!("{} datagrams", self.unopened)
                },
                self.settings.port
            );
            self.unopened = 0;
            self.said_unopened = Some(Instant::now());
        }
        if self.announced.is_none_or(|at| at.elapsed() >= ANNOUNCE) {
            self.say_silence(Instant::now())?;
            self.announce();
        }
        if self.tidied.elapsed() >= TIDY {
            self.tidied = Instant::now();
            let epoch = now();
            self.outbox.prune(epoch)?;
            self.receiving.tidy();
            self.heard.retain(|_, heard| epoch <= heard.sunset);
            self.outbox.forget_made(Instant::now());
            if !self.waiting.is_empty() {
                // A change waiting past its sunset is dropped.
                self.apply(place, Vec::new())?;
            }
        }
        Ok(())
    }

    /// Looks for its own changes when a look is due, and takes what fits
    /// under the backpressure line into the outbox.
    fn look(&mut self, place: &mut dyn Place) -> Result<(), Error> {
        // A look that stopped at the backpressure line looks again once
        // acknowledgements have emptied half the outbox, not for every
        // change they settle; any other look waits its turn.
        let due = if self.scan_full {
            // Or once fewer changes wait for their first send than the
            // window holds, so first sends never run dry while acks drain:
            // a dry spell leaves the last changes sent nothing after them
            // to show a gap, and their repair waits on round trips.
            self.outbox.bytes() <= self.settings.backpressure / 2
                || (self.outbox.bytes() < self.settings.backpressure
                    && self.outbox.unsent() < self.window.whole())
        } else {
            self.outbox.bytes() < self.settings.backpressure
                && self
                    .scanned
                    .is_none_or(|at| at.elapsed() >= SCAN.max(self.scan_took * 2))
        };
        if due {
            let started = Instant::now();
            // Room for the segment index to grow by the segments added.
            let budget = self
                .settings
                .backpressure
                .saturating_sub(self.outbox.bytes() + INDEX_ROOM);
            let peers = &self.peers;
            let found = self.local.changes(
                place,
                self.settings,
                &self.sign[0],
                now(),
                budget,
                |envelope| Outbox::weigh(envelope, peers),
            )?;
            self.scan_full = found.full;
            if !found.found.is_empty() {
                // In the outbox first, then kept as each key's last hash:
                // a step that fails leaves the rows to be found again.
                self.outbox.add(&found.found, &self.peers)?;
            }
            self.local.keep(&found)?;
            self.scanned = Some(Instant::now());
            self.scan_took = started.elapsed();
        }
        Ok(())
    }

    fn send(&self, message: &Message, (to, key): (SocketAddr, usize)) -> std::io::Result<()> {
        self.socket
            .send_to(&seal(message, &self.seal[key]), to)
            .map(drop)?;
        self.sent.set(self.sent.get() + 1);
        Ok(())
    }

    /// How many resend datagrams may go now, so resends never take more
    /// than a quarter of what the node sends (FR-SMUGGLR-078 rev 20).
    fn resend_room(&self) -> usize {
        let (sent, resent) = (self.sent.get(), self.resent.get());
        let others = sent.saturating_sub(resent);
        // About 24% of the total, just under the quarter: the counts halve and
        // round, and aiming at the line goes over it by a datagram. No lower: a
        // flood at 10% loss needs nearly all of it to repair within a second.
        usize::try_from((others * 8 / 25).saturating_sub(resent)).unwrap_or(usize::MAX)
    }

    fn change(
        &self,
        envelope: &Envelope,
        resend: bool,
        to: (SocketAddr, usize),
    ) -> std::io::Result<()> {
        self.send(
            &Message::Change {
                sender: self.settings.node.clone(),
                envelope: Box::new(envelope.clone()),
                resend,
            },
            to,
        )
    }

    /// Where a message for `peer` alone goes: its last-seen address, or the
    /// broadcast address for a peer in this node's own socket group or one
    /// whose address is not known.
    fn address(&self, peer: &str) -> (SocketAddr, usize) {
        let address =
            unicast(self.addresses.get(peer), &self.own, self.settings.port).unwrap_or(self.to);
        (address, self.keys.get(peer).copied().unwrap_or(0))
    }

    /// Where a change's first send goes: each known peer's address, once
    /// each; a node that knows no peer yet says it to whoever can hear.
    fn destinations(&self) -> BTreeSet<(SocketAddr, usize)> {
        if self.peers.is_empty() {
            return std::iter::once(self.to)
                .chain(self.named_addresses())
                .map(|to| (to, 0))
                .collect();
        }
        self.peers.iter().map(|peer| self.address(peer)).collect()
    }

    /// Says the node is here: by broadcast, and to each address in the
    /// peers setting.
    fn announce(&mut self) {
        self.announced = Some(Instant::now());
        let announce = Message::Announce {
            sender: self.settings.node.clone(),
        };
        // A lost announcement is said again at the next.
        let _ = self.send(&announce, (self.to, 0));
        for peer in self.named_addresses() {
            let _ = self.send(&announce, (peer, 0));
        }
    }

    /// A message under this node's own name: its own broadcast come back, or
    /// another machine of that name.
    fn hear_own_name(&mut self, message: &Message, from: SocketAddr) {
        let name = &self.settings.node;
        match message {
            // Only a node that has joined claims the name, so two starting
            // at once do not both give way.
            Message::Wazzup { start, .. }
                if *start != self.start && Instant::now() >= self.joining_until =>
            {
                let taken = Message::NameTaken {
                    sender: name.clone(),
                    start: *start,
                };
                let _ = self.send(&taken, (from, 0));
            }
            Message::NameTaken { start, .. } if *start == self.start => {
                self.clash = Some(Error::NameTaken(name.clone()));
            }
            Message::Change { envelope, .. }
                if envelope.node == *name
                    && !self.outbox.made(&envelope.signature, Instant::now()) =>
            {
                self.clash = Some(Error::NameClash(name.clone()));
            }
            // The node hears its own broadcasts: from its own addresses.
            _ => {
                self.own.insert(from.ip());
            }
        }
    }

    /// Says the first wazzup of this start, at most every [`WAZZUP_EVERY`].
    fn say_wazzup(&mut self) {
        if self
            .said_wazzup
            .is_some_and(|at| at.elapsed() < WAZZUP_EVERY)
        {
            return;
        }
        self.said_wazzup = Some(Instant::now());
        let wazzup = Message::Wazzup {
            sender: self.settings.node.clone(),
            start: self.start,
            since: self.since,
            id: NAME_ONLY,
            n: 0,
            count: 1,
            lines: Vec::new(),
        };
        // A lost wazzup is said again.
        let _ = self.send(&wazzup, (self.to, 0));
        for peer in self.named_addresses() {
            let _ = self.send(&wazzup, (peer, 0));
        }
    }

    /// The wazzup's work, on a node that has joined: its own first wazzup,
    /// what peers asked, what they answered, and parts still unanswered.
    fn joined(&mut self, place: &mut dyn Place) -> Result<(), Error> {
        for (peer, named) in self.outbox.take_expired() {
            println!("{}", named_line(&peer, &named));
        }
        if self.ask_on_joining {
            self.ask_on_joining = false;
            self.ask(None)?;
        }
        // With a stash on its way the rows here are about to change: answered
        // now, an empty row settles a delete the stash then undoes. The asker
        // says each part again until it is answered.
        if self.stashes.on_its_way() {
            self.wazzups.clear();
        }
        for wazzup in std::mem::take(&mut self.wazzups) {
            self.answer_wazzup(place, wazzup)?;
        }
        for answer in std::mem::take(&mut self.answers) {
            self.take_answer(place, answer)?;
        }
        self.say_parts();
        self.tend_stashes(place)
    }

    /// Takes a message about a stash.
    fn hear_stash(&mut self, message: Message) {
        match message {
            Message::StashWanted { sender } => {
                // Only a node that is itself up to date can help.
                let able = !self.stashes.wants
                    && self.stashes.taking.is_none()
                    && Instant::now() >= self.joining_until;
                let offered = self.stashes.offered.get(&sender);
                let due = offered.is_none_or(|(_, at)| at.elapsed() >= WANT_AGAIN);
                if able && due && !self.store_too_large_to_stash(&sender) {
                    let id = OsRng.next_u64();
                    self.stashes
                        .offered
                        .insert(sender.clone(), (id, Instant::now()));
                    let offer = Message::StashOffer {
                        sender: self.settings.node.clone(),
                        to: sender.clone(),
                        id,
                    };
                    let _ = self.send(&offer, self.address(&sender));
                }
            }
            Message::StashOffer { sender, to, id } => {
                if to == self.settings.node
                    && self.stashes.wants
                    && self.stashes.taking.is_none()
                    && self.stashes.accepted.is_none()
                {
                    self.stashes.accepted = Some((sender.clone(), id, Instant::now()));
                    let accept = Message::StashAccept {
                        sender: self.settings.node.clone(),
                        id,
                    };
                    let _ = self.send(&accept, self.address(&sender));
                }
            }
            Message::StashAccept { sender, id } => {
                if self
                    .stashes
                    .offered
                    .get(&sender)
                    .is_some_and(|(made, _)| *made == id)
                    && !self.stashes.giving.iter().any(|giving| giving.id == id)
                    && !self.stashes.to_give.iter().any(|(_, giving)| *giving == id)
                {
                    self.stashes.to_give.push((sender, id));
                }
            }
            Message::StashReady {
                sender,
                id,
                bytes,
                count,
            } => {
                let ours = self
                    .stashes
                    .accepted
                    .as_ref()
                    .is_some_and(|(peer, accepted, _)| *peer == sender && *accepted == id);
                if ours && self.stashes.taking.is_none() {
                    self.stashes.accepted = None;
                    self.stashes.taking = Taking::new(sender.clone(), id, bytes, count);
                    if self.stashes.taking.is_some() {
                        println!("smugglr mesh: taking a stash of {bytes} bytes from {sender}");
                    } else {
                        println!(
                            "smugglr mesh: refused a stash from {sender}: {bytes} bytes in {count} parts"
                        );
                    }
                }
            }
            Message::StashPart { id, n, data, .. } => {
                if let Some(taking) = self
                    .stashes
                    .taking
                    .as_mut()
                    .filter(|taking| taking.id == id)
                {
                    taking.take(n, &data);
                }
            }
            Message::StashHave {
                id, have, missing, ..
            } => {
                if let Some(giving) = self
                    .stashes
                    .giving
                    .iter_mut()
                    .find(|giving| giving.id == id)
                {
                    giving.heard(have, &missing);
                }
            }
            _ => {}
        }
    }

    /// A stash's work on each turn: asking for one, making those taken up,
    /// sending what is due, and taking in one that has arrived.
    fn tend_stashes(&mut self, place: &mut dyn Place) -> Result<(), Error> {
        self.ask_for_stash();
        for (peer, id) in std::mem::take(&mut self.stashes.to_give) {
            let bytes = self.make_stash(place)?;
            println!(
                "smugglr mesh: giving {peer} a stash of {} bytes",
                bytes.len()
            );
            self.stashes.giving.push(Giving::new(peer, id, bytes));
        }
        self.send_stashes()?;
        if let Some(taking) = self.stashes.taking.as_mut()
            && let Some((have, missing)) = taking.report_due()
        {
            let report = Message::StashHave {
                sender: self.settings.node.clone(),
                id: taking.id,
                have,
                missing,
            };
            let peer = taking.peer.clone();
            let _ = self.send(&report, self.address(&peer));
        }
        let arrived = self
            .stashes
            .taking
            .as_ref()
            .and_then(|taking| taking.whole().map(<[u8]>::to_vec));
        if let Some(bytes) = arrived {
            let peer = self
                .stashes
                .taking
                .as_ref()
                .map(|taking| taking.peer.clone());
            // It may be lost, and its maker waits to hear it: said a few times.
            if let (Some(peer), Some(taking)) = (&peer, &self.stashes.taking) {
                let done = Message::StashHave {
                    sender: self.settings.node.clone(),
                    id: taking.id,
                    have: u64::MAX,
                    missing: Vec::new(),
                };
                for _ in 0..3 {
                    let _ = self.send(&done, self.address(peer));
                }
            }
            self.take_stash(place, &bytes, peer.as_deref().unwrap_or_default())?;
            self.stashes.taking = None;
        } else if self.stashes.taking.as_ref().is_some_and(Taking::gone_quiet) {
            println!("smugglr mesh: a stash stopped arriving; asking again");
            self.stashes.taking = None;
            self.stashes.asking_since = None;
        }
        Ok(())
    }

    /// Whether this node's database is over the line for a stash, which it
    /// says once. A stash is held in memory at about 16 times the database, so
    /// offering one could take down a machine that is working. The node that
    /// asked goes on without it: its peers' resends still reach it, and a
    /// person can run the two commands. A place that is not a file has no size
    /// to read, and is offered.
    fn store_too_large_to_stash(&mut self, sender: &str) -> bool {
        let Ok(file) = std::fs::metadata(&self.place_address) else {
            return false;
        };
        let large = file.len() > self.settings.stash_max;
        if large && !self.stashes.said_too_large {
            self.stashes.said_too_large = true;
            println!(
                "smugglr mesh: {sender} needs a stash, and this database of {} bytes is over \
                 stash_max ({}), so none is offered; run smugglr stash and smugglr retrieve by \
                 hand if it does not catch up",
                file.len(),
                self.settings.stash_max
            );
        }
        large
    }

    /// A stash arrived and was not taken: asked for again, up to a point.
    fn stash_not_taken(&mut self) {
        self.stashes.failed += 1;
        self.stashes.asking_since = None;
        if self.stashes.failed >= MOST_FAILED {
            println!(
                "smugglr mesh: {MOST_FAILED} stashes in a row were not taken; going on without \
                 one, and what changed while away may stay different"
            );
            self.stashes.wants = false;
            self.stashes.away = false;
        }
    }

    /// Says this node needs a stash, while it does and nothing is on its way.
    fn ask_for_stash(&mut self) {
        if let Some((peer, id, at)) = self.stashes.accepted.clone() {
            if at.elapsed() >= GIVE_UP {
                self.stashes.accepted = None;
            } else if self
                .stashes
                .said_accept
                .is_none_or(|said| said.elapsed() >= ACCEPT_AGAIN)
            {
                // It may have been lost, and the offer's maker is waiting.
                self.stashes.said_accept = Some(Instant::now());
                let accept = Message::StashAccept {
                    sender: self.settings.node.clone(),
                    id,
                };
                let _ = self.send(&accept, self.address(&peer));
            }
        }
        let asked_since = *self.stashes.asking_since.get_or_insert_with(Instant::now);
        if self.stashes.wants
            && self.stashes.accepted.is_none()
            && self.stashes.taking.is_none()
            && asked_since.elapsed() >= NO_OFFER
        {
            println!(
                "smugglr mesh: no peer offered a stash; going on without one, and what changed \
                 while away may stay different"
            );
            self.stashes.wants = false;
            self.stashes.away = false;
        }
        let waiting = self.stashes.taking.is_some() || self.stashes.accepted.is_some();
        if !self.stashes.wants
            || waiting
            || self
                .stashes
                .said_wanted
                .is_some_and(|at| at.elapsed() < WANT_AGAIN)
        {
            return;
        }
        self.stashes.said_wanted = Some(Instant::now());
        let wanted = Message::StashWanted {
            sender: self.settings.node.clone(),
        };
        // A lost one is said again.
        let _ = self.send(&wanted, (self.to, 0));
        for peer in self.named_addresses() {
            let _ = self.send(&wanted, (peer, 0));
        }
        for peer in &self.peers {
            let _ = self.send(&wanted, self.address(peer));
        }
    }

    /// How a stash here is made and taken: multi's own rules.
    fn multi_settings(&self, key: [u8; 32]) -> smugglr_multi::Settings {
        smugglr_multi::Settings {
            store: self.settings.store.clone(),
            key,
            node: self.settings.node.clone(),
            targets: Vec::new(),
            graveyard: self.settings.graveyard,
            now: now(),
            sync_mode: self.settings.sync_mode,
            steering: self.settings.steering.clone(),
            ignore: self.settings.ignore.clone(),
        }
    }

    /// The text of a whole stash of this node's database.
    fn make_stash(&self, place: &mut dyn Place) -> Result<Vec<u8>, Error> {
        let settings = self.multi_settings(self.sign[0]);
        // What the node has not looked at yet is a change since what it noted.
        self.local.note_for_retrieve(
            &*settings.store,
            place.address(),
            settings.now,
            &[],
            false,
        )?;
        let mut blob = smugglr_multi::stash(place, &settings, true, |_| Ok(()))
            .map_err(|err| Error::Shape(err.to_string()))?;
        blob.graveyard.extend(self.local.live_tombstones(now()));
        blob.sign(&self.sign[0]);
        Ok(blob.to_json().into_bytes())
    }

    /// Sends each stash what is due; one the peer has whole ends with a check
    /// on what that peer is owed, since its rows have just changed.
    fn send_stashes(&mut self) -> Result<(), Error> {
        let mut giving = std::mem::take(&mut self.stashes.giving);
        let mut done = Vec::new();
        giving.retain_mut(|stash| {
            if stash.ready_due() {
                let ready = Message::StashReady {
                    sender: self.settings.node.clone(),
                    id: stash.id,
                    bytes: stash.len(),
                    count: stash.count(),
                };
                let _ = self.send(&ready, self.address(&stash.peer));
            }
            let to = self.address(&stash.peer);
            for n in stash.due(PER_TICK) {
                let part = Message::StashPart {
                    sender: self.settings.node.clone(),
                    id: stash.id,
                    n,
                    data: stash.part(n).to_vec(),
                };
                let _ = self.send(&part, to);
            }
            if stash.done() {
                done.push(stash.peer.clone());
                return false;
            }
            !stash.gone_quiet()
        });
        self.stashes.giving.append(&mut giving);
        for peer in done {
            println!("smugglr mesh: {peer} has its stash");
            self.ask(Some(peer))?;
        }
        Ok(())
    }

    /// Takes a stash that has arrived whole: checks its maker's signature,
    /// retrieves it, notes what that left, then says wazzup for what changed
    /// since it was made.
    fn take_stash(&mut self, place: &mut dyn Place, bytes: &[u8], peer: &str) -> Result<(), Error> {
        let blob = std::str::from_utf8(bytes)
            .ok()
            .and_then(smugglr_multi::Blob::from_json);
        let signed = blob
            .as_ref()
            .and_then(|blob| self.sign.iter().find(|key| blob.verify(key)).copied());
        let (Some(blob), Some(key)) = (blob, signed) else {
            println!("smugglr mesh: the stash from {peer} does not check");
            self.stash_not_taken();
            return Ok(());
        };
        let owed = self.outbox.owed_changes(None)?;
        let (store, away) = (&*self.settings.store, self.stashes.away);
        self.local
            .note_for_retrieve(store, place.address(), now(), &owed, away)?;
        let settings = self.multi_settings(key);
        let record = smugglr_multi::retrieve(place, std::slice::from_ref(&blob), &settings, &[])
            .map_err(|err| Error::Shape(err.to_string()))?;
        // Rows stopped by `--sync-mode` are named by the retrieve and stay as
        // they are, and the others are taken. A stash refused took nothing, so
        // it is asked for again.
        if refused(&record) {
            println!(
                "smugglr mesh: the stash from {peer} was not taken ({:?})",
                record.status
            );
            self.stash_not_taken();
            return Ok(());
        }
        for line in left_as_they_are(&record, peer) {
            println!("{line}");
        }
        self.local.took_stash(place, &blob)?;
        self.stashes.wants = false;
        self.stashes.away = false;
        self.stashes.failed = 0;
        self.since = now();
        println!(
            "smugglr mesh: caught up by a stash from {peer}: {} rows, retrieve {:?}",
            blob.changes.len(),
            record.status
        );
        self.ask(None)
    }

    /// Begins a wazzup about the changes owed: to `only`, or to every peer.
    fn ask(&mut self, only: Option<String>) -> Result<(), Error> {
        let asked = self
            .outbox
            .owed_changes(only.as_deref())?
            .iter()
            .map(Asked::of)
            .collect();
        self.last_ask += 1;
        self.asking.push(Asking::new(self.last_ask, asked, only));
        Ok(())
    }

    /// Says each part a peer it asks has not answered, at most every
    /// [`ASK_AGAIN`]; a wazzup ends once no peer that is still heard owes an
    /// answer.
    fn say_parts(&mut self) {
        let mut asking = std::mem::take(&mut self.asking);
        asking.retain_mut(|wazzup| {
            if wazzup.last_said.is_some_and(|at| at.elapsed() < ASK_AGAIN) {
                return true;
            }
            let first = wazzup.last_said.is_none();
            wazzup.last_said = Some(Instant::now());
            // A batch over this node's line goes first as one part, whose
            // count is enough to be told it is too much. A peer that answers
            // it instead has a larger line, and gets the rest.
            let limit =
                usize::try_from(self.settings.mesh_wire / DATAGRAM as u64).unwrap_or(usize::MAX);
            let count = wazzup.parts.len();
            let over = count > limit;
            let mut owing = false;
            let peers: Vec<String> = self
                .peers
                .iter()
                .filter(|peer| wazzup.asks(peer) && self.still_heard(peer))
                .cloned()
                .collect();
            for peer in &peers {
                let unanswered = wazzup.unanswered(peer);
                owing |= !unanswered.is_empty();
                let to = self.address(peer);
                let first_only = over && !wazzup.heard_from(peer);
                for n in unanswered {
                    if !first_only || n == 0 {
                        let _ = self.send(&self.wazzup_part(wazzup, n), to);
                    }
                }
            }
            if first && wazzup.only.is_none() {
                // Peers not heard yet are told by whoever can hear.
                let mut to = vec![self.to];
                to.extend(self.named_addresses());
                for n in 0..if over { 1 } else { count } {
                    for to in &to {
                        let _ = self.send(&self.wazzup_part(wazzup, n as u64), (*to, 0));
                    }
                }
            }
            owing || first
        });
        self.asking.append(&mut asking);
    }

    fn wazzup_part(&self, wazzup: &Asking, n: u64) -> Message {
        let lines = wazzup
            .parts
            .get(usize::try_from(n).unwrap_or(usize::MAX))
            .map(|part| part.iter().map(|one| one.line.clone()).collect())
            .unwrap_or_default();
        Message::Wazzup {
            sender: self.settings.node.clone(),
            start: self.start,
            since: self.since,
            id: wazzup.id,
            n,
            count: wazzup.parts.len() as u64,
            lines,
        }
    }

    fn still_heard(&self, peer: &str) -> bool {
        self.heard_at
            .get(peer)
            .is_some_and(|at| at.elapsed() < HEARD_WITHIN)
    }

    /// Answers one part of a peer's wazzup from the rows here, and on its
    /// first part makes what that peer is owed due at once.
    fn answer_wazzup(&mut self, place: &mut dyn Place, wazzup: Wazzup) -> Result<(), Error> {
        let Wazzup {
            peer,
            start,
            id,
            n,
            count,
            lines,
        } = wazzup;
        let too_much = count.saturating_mul(DATAGRAM as u64) > self.settings.mesh_wire
            || self.outbox.owed_bytes(&peer) > self.settings.mesh_wire;
        let rows = if too_much {
            Vec::new()
        } else {
            self.local.rows_now(place, &lines)?
        };
        if !too_much && self.woken_by.insert(peer.clone(), (start, id)) != Some((start, id)) {
            let sending = &self.sending;
            self.outbox
                .all_due_now(&peer, |change| sending.sends(change));
        }
        let answer = Message::Answer {
            sender: self.settings.node.clone(),
            id,
            n,
            too_much,
            rows,
        };
        // A lost answer is asked for again.
        let _ = self.send(&answer, self.address(&peer));
        Ok(())
    }

    /// Settles what one answer proves, and names the rest once the peer has
    /// answered every part.
    fn take_answer(&mut self, place: &mut dyn Place, answer: Answer) -> Result<(), Error> {
        let Answer {
            peer,
            id,
            n,
            too_much,
            rows,
        } = answer;
        let Some(at) = self.asking.iter().position(|wazzup| wazzup.id == id) else {
            return Ok(());
        };
        if too_much {
            self.asking[at].answered_all(&peer);
            self.told_too_much_by(&peer, place.address())?;
            return Ok(());
        }
        let part = self.asking[at]
            .parts
            .get(usize::try_from(n).unwrap_or(usize::MAX))
            .cloned()
            .unwrap_or_default();
        // An answer that does not match its part is asked for again.
        if rows.len() != part.len() || !self.asking[at].answered(&peer, n) {
            return Ok(());
        }
        let lines: Vec<Line> = part.iter().map(|one| one.line.clone()).collect();
        let mine = self.local.rows_now(place, &lines)?;
        for ((asked, row), here) in part.iter().zip(&rows).zip(&mine) {
            match settle((asked.from, asked.line.to), here.hash, row) {
                Settled::Has => {
                    if let Some(acked) = self.outbox.ack(&asked.signature, &peer) {
                        self.acked(&peer, acked);
                    }
                }
                Settled::Send if !self.sending.sends(&asked.signature) => {
                    self.outbox.due_now(&asked.signature, &peer);
                }
                Settled::Send => {}
                Settled::Named => self.asking[at].name(&peer, asked),
            }
        }
        if let Some(line) = self.asking[at].take_named(&peer) {
            println!("{line}");
        }
        Ok(())
    }

    /// A peer says there is too much for the wire: the record says how to
    /// catch up, once, and names what this node has not had acknowledged.
    fn told_too_much_by(&mut self, peer: &str, place: &str) -> Result<(), Error> {
        if !self.told_too_much.insert(peer.to_owned()) {
            return Ok(());
        }
        self.stashes.wants = true;
        self.stashes.asking_since = None;
        println!(
            "smugglr mesh: {peer} says there is too much for the wire. Catch up with: smugglr \
             stash <a peer's place> <dir> --key-file <path> --node <name> --whole, then smugglr \
             retrieve {place} <dir> --key-file <path> --node {}",
            self.settings.node
        );
        let named: Vec<String> = self
            .outbox
            .owed_changes(Some(peer))?
            .iter()
            .map(|envelope| {
                format!(
                    "{} {:?} (change {})",
                    envelope.change.table,
                    envelope.change.key,
                    hex(&envelope.signature)
                )
            })
            .collect();
        if !named.is_empty() {
            println!("{}", named_line(peer, &named));
        }
        Ok(())
    }

    /// A person has taken `node` off the mesh: nothing more is owed to it,
    /// and the peers are told, once.
    fn hear_remove(&mut self, node: &str) {
        if !self.removed.insert(node.to_owned()) {
            return;
        }
        self.outbox.remove_target(node);
        self.peers.remove(node);
        self.addresses.remove(node);
        self.peers_unsaved = true;
        self.silent.remove(node);
        self.save_removed();
        println!("smugglr mesh: {node} is taken off the mesh; nothing more is owed to it");
        let remove = Message::Remove {
            sender: self.settings.node.clone(),
            node: node.to_owned(),
        };
        let to: BTreeSet<(SocketAddr, usize)> = self.destinations();
        for to in to {
            let _ = self.send(&remove, to);
        }
    }

    fn save_removed(&self) {
        let text = serde_json::json!(self.removed).to_string();
        // A failed write costs this only after a restart, when the node is
        // told again or a person says it again.
        let _ = self.settings.store.replace(&self.removed_file, &text);
    }

    /// What the peers setting names now.
    fn named_addresses(&self) -> Vec<SocketAddr> {
        self.named
            .lock()
            .map(|named| named.clone())
            .unwrap_or_default()
    }

    /// Keeps a wazzup's part, or an answer to one, for where the database
    /// can be read. The first copies of a start, before it joins, ask only
    /// after the name.
    fn queue(&mut self, message: Message) {
        match message {
            Message::Wazzup {
                sender,
                start,
                id,
                n,
                count,
                lines,
                ..
            } if id != NAME_ONLY => self.wazzups.push(Wazzup {
                peer: sender,
                start,
                id,
                n,
                count,
                lines,
            }),
            Message::Answer {
                sender,
                id,
                n,
                too_much,
                rows,
            } => self.answers.push(Answer {
                peer: sender,
                id,
                n,
                too_much,
                rows,
            }),
            _ => {}
        }
    }

    /// Notes that `sender` was heard at `from`.
    fn note_sender(&mut self, sender: &str, message: &Message, from: SocketAddr) {
        if self.removed.contains(sender) {
            // A node heard again is not gone after all, and its changes must
            // not be lost for a person's mistake or a laptop that slept.
            println!("smugglr mesh: {sender} was taken off the mesh and is heard again");
            self.removed.remove(sender);
            self.save_removed();
        }
        let first = self
            .heard_at
            .insert(sender.to_owned(), Instant::now())
            .is_none();
        let moved = self.addresses.insert(sender.to_owned(), from) != Some(from);
        self.peers_unsaved |= moved;
        if (first || moved) && matches!(message, Message::Announce { .. } | Message::Wazzup { .. })
        {
            // A peer heard for the first time, or at a new address, hears
            // this node back, so each knows the other.
            let _ = self.send(
                &Message::Announce {
                    sender: self.settings.node.clone(),
                },
                self.address(sender),
            );
        }
        if self.peers.insert(sender.to_owned()) {
            self.outbox.heard(sender);
            self.sending.heard(sender);
        }
    }

    /// Takes in one message from another node; a change it does not have
    /// yet joins `batch`.
    fn hear(&mut self, message: Message, from: SocketAddr, batch: &mut Vec<(String, Envelope)>) {
        if let Message::Remove { node, .. } = &message {
            self.hear_remove(&node.clone());
            return;
        }
        let sender = message.sender().to_owned();
        if sender == self.settings.node {
            self.hear_own_name(&message, from);
            return;
        }
        self.note_sender(&sender, &message, from);
        match message {
            Message::Announce { .. } | Message::NameTaken { .. } | Message::Remove { .. } => {}
            message @ (Message::StashWanted { .. }
            | Message::StashOffer { .. }
            | Message::StashAccept { .. }
            | Message::StashReady { .. }
            | Message::StashPart { .. }
            | Message::StashHave { .. }) => self.hear_stash(message),
            message @ (Message::Wazzup { .. } | Message::Answer { .. }) => self.queue(message),
            Message::Part {
                sender,
                id,
                n,
                count,
                data,
            } => self.hear_part(&sender, id, (n, count), &data, (from, batch)),
            Message::Refused { sender, maker, id } => {
                if maker == self.settings.node {
                    // Decided at the peer: acknowledged, and sent no more.
                    for change in self.sending.refused(&sender, &id) {
                        if let Some(acked) = self.outbox.ack(&change, &sender) {
                            self.acked(&sender, acked);
                        }
                    }
                }
            }
            Message::Parts {
                sender,
                maker,
                id,
                have,
                missing,
            } => {
                if maker == self.settings.node {
                    self.hear_parts(&sender, &id, &have, &missing);
                }
            }
            Message::Ack {
                sender,
                maker,
                changes,
            } => {
                if maker == self.settings.node {
                    for change in &changes {
                        if let Some(acked) = self.outbox.ack(change, &sender) {
                            self.acked(&sender, acked);
                        }
                    }
                }
            }
            Message::Change {
                sender,
                envelope,
                resend,
            } => {
                if envelope.node == self.settings.node {
                    return;
                }
                match self.heard.get_mut(&envelope.signature) {
                    Some(heard) if heard.has => {
                        heard.copies += 1;
                        if sender == envelope.node {
                            let maker = envelope.node.clone();
                            self.acks(BTreeMap::from([(maker, vec![envelope.signature])]));
                        }
                    }
                    Some(_) => batch.push((sender, *envelope)),
                    None => {
                        // Its first copy never arrived: lost on the way.
                        self.lost += usize::from(resend);
                        self.heard.insert(
                            envelope.signature,
                            Heard {
                                has: false,
                                copies: 0,
                                sunset: envelope.sunset,
                            },
                        );
                        batch.push((sender, *envelope));
                    }
                }
            }
        }
    }

    /// Takes in part `n` of `count` of a change from its maker `sender`; the
    /// whole change, once its last part arrives, is heard as if it came in
    /// one datagram.
    fn hear_part(
        &mut self,
        sender: &str,
        id: Id,
        (n, count): (u64, u64),
        data: &[u8],
        (from, batch): (SocketAddr, &mut Vec<(String, Envelope)>),
    ) {
        if let Some(Message::Change {
            envelope, resend, ..
        }) = self
            .receiving
            .part(sender, id, (n, count), data)
            .and_then(|whole| decode(&whole))
        {
            let change = Message::Change {
                sender: sender.to_owned(),
                envelope,
                resend,
            };
            self.hear(change, from, batch);
        }
    }

    /// `peer` has the parts `have` of this node's change keyed by `id`, and
    /// misses `missing`; each first acknowledgement grows the window as a
    /// change's does.
    fn hear_parts(&mut self, peer: &str, id: &Id, have: &[Range], missing: &[Range]) {
        let now = Instant::now();
        for round_trip in self.sending.ack(peer, id, have, missing, now) {
            self.acked(
                peer,
                Acked {
                    first: true,
                    seq: 0,
                    round_trip,
                },
            );
        }
    }

    /// Applies `batch` with the changes still waiting, acknowledging and
    /// arranging an echo for each it applies, and acknowledging a change it
    /// already had only when the copy came from its maker.
    fn apply(
        &mut self,
        place: &mut dyn Place,
        batch: Vec<(String, Envelope)>,
    ) -> Result<(), Error> {
        let epoch = now();
        let from_maker: BTreeSet<[u8; 32]> = batch
            .iter()
            .filter(|(sender, envelope)| *sender == envelope.node)
            .map(|(_, envelope)| envelope.signature)
            .collect();
        let mut seen = BTreeSet::new();
        let envelopes: Vec<Envelope> = std::mem::take(&mut self.waiting)
            .into_iter()
            .chain(batch.into_iter().map(|(_, envelope)| envelope))
            .filter(|envelope| seen.insert(envelope.signature))
            .collect();
        // One decision per signing key; a change no held key signed, or of
        // a table whose shape differs, is refused.
        let mut by_key: Vec<Vec<Envelope>> = vec![Vec::new(); self.sign.len()];
        let (most, address) = limit(place, self.settings);
        let mut acks: BTreeMap<String, Vec<[u8; 32]>> = BTreeMap::new();
        for envelope in envelopes {
            // A value over this node's limit (FR-SMUGGLR-071): named, and
            // decided, so acknowledged and not resent.
            let over = self.sign.iter().any(|key| envelope.verify(key))
                && self
                    .local
                    .table(&envelope.change.table)
                    .is_some_and(|table| refuse(&envelope, table, (most, &address)));
            if over {
                self.heard.insert(
                    envelope.signature,
                    Heard {
                        has: true,
                        copies: 0,
                        sunset: envelope.sunset,
                    },
                );
                acks.entry(envelope.node.clone())
                    .or_default()
                    .push(envelope.signature);
                continue;
            }
            match self.sign.iter().position(|key| envelope.verify(key)) {
                Some(_) if !self.local.same_shape(&envelope) => eprintln!(
                    "smugglr mesh: refused a change to {} from {}: its table's shape differs here",
                    envelope.change.table, envelope.node
                ),
                Some(at) => by_key[at].push(envelope),
                None => eprintln!(
                    "smugglr mesh: refused a change to {} from {}: key {} is not one this node holds",
                    envelope.change.table, envelope.node, envelope.key_id
                ),
            }
        }
        for (at, envelopes) in by_key.into_iter().enumerate() {
            if envelopes.is_empty() {
                continue;
            }
            let sign = self.sign[at];
            let applied = self
                .local
                .apply(place, self.settings, &sign, &envelopes, epoch)?;
            let wrote: BTreeSet<[u8; 32]> = applied.wrote.iter().copied().collect();
            let has: BTreeSet<[u8; 32]> = applied.has.iter().copied().collect();
            let decided: BTreeSet<[u8; 32]> = applied.decided.iter().copied().collect();
            for envelope in envelopes {
                let change = envelope.signature;
                if decided.contains(&change) {
                    // Stopped or dropped and named: decided, so acknowledged,
                    // and its maker stops resending it (FR-SMUGGLR-078 rev
                    // 24).
                    self.heard.insert(
                        change,
                        Heard {
                            has: true,
                            copies: 0,
                            sunset: envelope.sunset,
                        },
                    );
                    acks.entry(envelope.node.clone()).or_default().push(change);
                    continue;
                }
                if !has.contains(&change) {
                    continue;
                }
                self.heard.insert(
                    change,
                    Heard {
                        has: true,
                        copies: 0,
                        sunset: envelope.sunset,
                    },
                );
                if wrote.contains(&change) || from_maker.contains(&change) {
                    acks.entry(envelope.node.clone()).or_default().push(change);
                }
                if wrote.contains(&change) {
                    // Echo is redundancy, not repair: past ECHOES waiting,
                    // the oldest is let go rather than hold a flood's every
                    // change in memory.
                    if self.echoes.len() >= ECHOES {
                        self.echoes.pop_front();
                    }
                    self.echoes
                        .push_back((Instant::now() + echo_wait(), envelope));
                }
            }
            self.waiting.extend(applied.waiting);
        }
        self.acks(acks);
        Ok(())
    }

    /// What `peer`'s acknowledgement of one change tells: the window grows
    /// on a first acknowledgement; the peer's round trip is measured, and a
    /// round trip far beyond it is acknowledgements slowing.
    fn acked(&mut self, peer: &str, acked: Acked) {
        if let Some((since, _)) = self.silent.remove(peer) {
            println!(
                "smugglr mesh: {peer} is acknowledging again after {}",
                span(since.elapsed().as_secs())
            );
        }
        if acked.first {
            self.window.acked();
        }
        let now = Instant::now();
        let first = acked.round_trip.unwrap_or(Duration::from_secs(1));
        let timing = self.timing.entry(peer.to_owned()).or_insert(Timing {
            round_trip: first,
            variation: first / 2,
            last_ack: now,
            highest: 0,
        });
        timing.last_ack = now;
        timing.highest = timing.highest.max(acked.seq);
        if let Some(sample) = acked.round_trip {
            let slowing = sample > timing.round_trip * 4 && sample > SLOWING;
            timing.measure(sample);
            if slowing {
                self.window.congested("acknowledgements slowing");
            }
        }
    }

    /// Refuses, loudly, a change the system will not send as one datagram:
    /// names its row and the catch-up, and lets it go from the outbox so it
    /// never holds up the changes after it.
    fn refuse_too_large(&mut self, envelope: &Envelope) {
        println!(
            "smugglr mesh: a change to {} {:?} is too large for one datagram and is not sent; \
             catch it up with smugglr stash and smugglr retrieve",
            envelope.change.table, envelope.change.key
        );
        self.outbox.forget(&envelope.signature);
    }

    /// Acknowledges each maker's changes, [`ACKS`] to a datagram.
    fn acks(&self, acks: BTreeMap<String, Vec<[u8; 32]>>) {
        for (maker, changes) in acks {
            for changes in changes.chunks(ACKS) {
                // A lost acknowledgement is covered by the maker's resend.
                let _ = self.send(
                    &Message::Ack {
                        sender: self.settings.node.clone(),
                        maker: maker.clone(),
                        changes: changes.to_vec(),
                    },
                    self.address(&maker),
                );
            }
        }
    }

    /// The message of `envelope` sent as `resend`, and whether it is too
    /// large for one datagram, so it goes in parts.
    fn message(&self, envelope: &Envelope, resend: bool) -> (Vec<u8>, bool) {
        let message = encode(&Message::Change {
            sender: self.settings.node.clone(),
            envelope: Box::new(envelope.clone()),
            resend,
        });
        let large = sealed_len(message.len()) > DATAGRAM;
        (message, large)
    }

    /// Sends `pieces`, each unicast to its peer; how many went, and whether
    /// the send buffer was full.
    fn send_pieces(&self, pieces: Vec<Piece>) -> (usize, bool) {
        let mut sent = 0;
        for piece in pieces {
            let part = Message::Part {
                sender: self.settings.node.clone(),
                id: piece.id,
                n: piece.n,
                count: piece.count,
                data: piece.data,
            };
            match self.send(&part, self.address(&piece.peer)) {
                Ok(()) => sent += 1,
                Err(err) if full(&err) => return (sent, true),
                // Not acknowledged, so it is resent.
                Err(_) => {}
            }
        }
        (sent, false)
    }

    /// Sends what is due this tick: first sends within the window, then
    /// resends within the quarter, then echoes. A change too large for one
    /// datagram goes in parts, which share the window and the quarter. A
    /// full send buffer ends the tick.
    fn send_due(&mut self) -> Result<(), Error> {
        let instant = Instant::now();
        if self.counted.elapsed() >= COUNTED {
            // The quarter is of what the node has sent lately.
            self.counted = instant;
            self.sent.set(self.sent.get() / 2);
            self.resent.set(self.resent.get() / 2);
        }
        let outbox = &self.outbox;
        self.sending
            .retain(|change, peer| outbox.owes(change, peer));
        let Some((firsts, mut sent)) = self.send_firsts()? else {
            return Ok(());
        };
        // Parts take turns with first sends under the same window: a change
        // in parts already holds one place in it, waiting on its parts, so
        // its parts are held to the window on their own and never wait on
        // it.
        let room = self
            .window
            .whole()
            .saturating_sub(self.sending.in_flight())
            .min(PER_TICK.saturating_sub(sent));
        let parts = self.sending.firsts(room, instant);
        let first_parts = parts.len();
        let (went, full) = self.send_pieces(parts);
        sent += went;
        if full {
            self.window.congested(FULL);
            return Ok(());
        }
        // When no first send could go (none left, or the window is held by
        // changes waiting on repair), repair is all the node can do, and the
        // quarter would leave it waiting on sends that cannot come.
        let quarter = if firsts > 0 || first_parts > 0 {
            self.resend_room()
        } else if self.outbox.unsent() == 0 {
            self.resend_room().max(IDLE_RESENDS)
        } else {
            // The window is held by changes waiting on repair: just enough
            // resends to free it.
            self.resend_room().max(BLOCKED_RESENDS)
        };
        let room = quarter.min(PER_TICK.saturating_sub(sent));
        let Some((resent, changes)) = self.resend_due(instant, room)? else {
            return Ok(());
        };
        sent += resent;
        self.say_resent(changes, instant);
        self.send_echoes(instant, sent);
        Ok(())
    }

    /// How many of the node's changes hold a place in the window.
    fn in_flight(&self) -> usize {
        let now = Instant::now();
        self.outbox.in_flight(now, |peer| {
            self.heard_at
                .get(peer)
                .is_some_and(|at| now.duration_since(*at) < HEARD_WITHIN)
        })
    }

    /// How many first sends, of changes or parts, the window has room for,
    /// `sent` datagrams already gone this tick.
    fn room(&self, sent: usize) -> usize {
        self.window
            .whole()
            .saturating_sub(self.in_flight() + self.sending.in_flight())
            .min(PER_TICK.saturating_sub(sent))
    }

    /// Sends the first sends the window has room for, each change in one
    /// datagram to each peer, or begun in parts; gives how many changes it
    /// took and how many datagrams went, `None` once the send buffer is
    /// full.
    fn send_firsts(&mut self) -> Result<Option<(usize, usize)>, Error> {
        let to = self.destinations();
        let firsts = self.outbox.first_sends(self.room(0))?;
        let mut sent = 0;
        'firsts: for (at, envelope) in firsts.iter().enumerate() {
            let (message, large) = self.message(envelope, false);
            if large {
                self.sending.start(
                    envelope.signature,
                    (envelope.change.from, envelope.change.to.unwrap_or_default()),
                    message,
                    &self.peers,
                );
                continue;
            }
            let before = sent;
            for to in &to {
                match self.change(envelope, false, *to) {
                    Ok(()) => sent += 1,
                    Err(err) if too_large(&err) => {
                        self.refuse_too_large(envelope);
                        continue 'firsts;
                    }
                    Err(err) if full(&err) => {
                        self.window.congested(FULL);
                        self.outbox.unsend(&firsts[at..]);
                        return Ok(None);
                    }
                    // One address refused keeps nothing from the others: the
                    // change stays owed to its peer, and is resent.
                    Err(_) => {}
                }
            }
            if sent == before {
                // Refused by all, as with no network: it still waits to go.
                self.outbox.unsend(&firsts[at..]);
                return Ok(Some((at, sent)));
            }
        }
        Ok(Some((firsts.len(), sent)))
    }

    /// Resends up to `room` datagrams at `instant`: changes due, a change in
    /// parts as the parts its peers miss; gives how many datagrams went and
    /// how many changes, `None` once the send buffer is full.
    fn resend_due(
        &mut self,
        instant: Instant,
        room: usize,
    ) -> Result<Option<(usize, usize)>, Error> {
        let sending = &self.sending;
        let resends = self
            .outbox
            .resends(instant, &self.timing, room, |change, peer| {
                sending.busy(change, peer, instant)
            })?;
        let (mut resent, mut changes) = (0, 0);
        'resends: for (envelope, owed) in &resends {
            let (message, large) = self.message(envelope, true);
            if large {
                if !self.sending.sends(&envelope.signature) {
                    self.sending.start(
                        envelope.signature,
                        (envelope.change.from, envelope.change.to.unwrap_or_default()),
                        message,
                        &self.peers,
                    );
                }
                for peer in owed {
                    self.sending.again(&envelope.signature, peer);
                }
                changes += 1;
                continue;
            }
            // One unicast to each owed peer elsewhere; one broadcast covers
            // those on this machine or not yet located.
            let mut to: BTreeSet<(SocketAddr, usize)> =
                owed.iter().map(|peer| self.address(peer)).collect();
            if to.is_empty() {
                to.insert((self.to, 0));
            }
            let before = resent;
            for to in to {
                if resent >= room {
                    break 'resends;
                }
                match self.change(envelope, true, to) {
                    Ok(()) => {}
                    Err(err) if too_large(&err) => {
                        self.refuse_too_large(envelope);
                        continue 'resends;
                    }
                    Err(err) if full(&err) => {
                        self.window.congested(FULL);
                        return Ok(None);
                    }
                    Err(_) => continue,
                }
                self.resent.set(self.resent.get() + 1);
                resent += 1;
            }
            changes += usize::from(resent > before);
        }
        // The parts a peer misses, within what is left of the quarter.
        let timing = &self.timing;
        let pieces = self.sending.resends(
            instant,
            |peer| {
                timing
                    .get(peer)
                    .filter(|timing| timing.acknowledging(instant))
                    .map(Timing::wait)
            },
            room.saturating_sub(resent),
        );
        let (went, full) = self.send_pieces(pieces);
        self.resent.set(self.resent.get() + went as u64);
        resent += went;
        if full {
            self.window.congested(FULL);
            return Ok(None);
        }
        Ok(Some((resent, changes)))
    }

    /// Names each peer that owes acknowledgements and has given none for
    /// [`SILENCE`], at most every [`SAY_SILENCE`] while that lasts.
    fn say_silence(&mut self, now: Instant) -> Result<(), Error> {
        let peers: Vec<String> = self.peers.iter().cloned().collect();
        for peer in peers {
            let Some((count, oldest)) = self.outbox.owed(&peer) else {
                self.silent.remove(&peer);
                continue;
            };
            let since = self
                .timing
                .get(&peer)
                .map_or(oldest, |timing| timing.last_ack.max(oldest));
            let said = self.silent.get(&peer).map(|(_, said)| *said);
            if silence_due(
                now.duration_since(since),
                said.map(|at| now.duration_since(at)),
            ) {
                let heard = self.heard_at.get(&peer).map(|at| now.duration_since(*at));
                println!(
                    "{}",
                    silence_line(&peer, now.duration_since(since), count, heard)
                );
                self.silent.insert(peer.clone(), (since, now));
                // A peer still heard is holding something: ask it, so what
                // its rows prove is settled with nobody watching.
                let asked = self
                    .asking
                    .iter()
                    .any(|wazzup| wazzup.only.as_deref() == Some(&peer));
                if self.still_heard(&peer) && !asked {
                    self.ask(Some(peer))?;
                }
            }
        }
        Ok(())
    }

    /// Notes `changes` resent, and says so at most once a minute.
    fn say_resent(&mut self, changes: usize, instant: Instant) {
        self.resent_unsaid += changes;
        if self.resent_unsaid > 0 && self.said_resent.is_none_or(|at| at.elapsed() >= SAY_EVERY) {
            println!(
                "smugglr mesh: resent {} {} a peer had not acknowledged",
                self.resent_unsaid,
                if self.resent_unsaid == 1 {
                    "change"
                } else {
                    "changes"
                }
            );
            self.resent_unsaid = 0;
            self.said_resent = Some(instant);
        }
    }

    /// Sends the echoes due at `instant`, paced, `sent` datagrams already
    /// gone this tick.
    fn send_echoes(&mut self, instant: Instant, mut sent: usize) {
        // Echoes are paced too: each loops back to this node's own socket
        // as well, and a flood's echoes sent at once would fill it.
        let mut echoed = 0;
        while sent < PER_TICK
            && echoed < ECHOES_PER_TICK
            && self.echoes.front().is_some_and(|(due, _)| instant >= *due)
        {
            let Some((_, envelope)) = self.echoes.pop_front() else {
                break;
            };
            let copies = self
                .heard
                .get(&envelope.signature)
                .map_or(0, |heard| heard.copies);
            // Echo is redundancy: a change in parts is not echoed.
            if copies < self.settings.k && !self.message(&envelope, false).1 {
                match self.change(&envelope, false, (self.to, 0)) {
                    Ok(()) => {}
                    // An echo is redundancy: one refused is let go.
                    Err(err) if full(&err) => {
                        self.window.congested(FULL);
                        return;
                    }
                    Err(_) => continue,
                }
                sent += 1;
                echoed += 1;
            }
        }
    }
}

impl std::fmt::Debug for Node<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Node")
            .field("node", &self.settings.node)
            .field("peers", &self.peers)
            .finish_non_exhaustive()
    }
}

/// Whether the system refused a datagram for its size (EMSGSIZE): rows up
/// to that size go by IP fragmentation; past it, a change cannot go as one.
fn too_large(err: &std::io::Error) -> bool {
    let code = err.raw_os_error();
    if cfg!(any(target_os = "linux", target_os = "android")) {
        code == Some(90)
    } else if cfg!(windows) {
        code == Some(10_040)
    } else {
        code == Some(40)
    }
}

/// Whether the system had no room for a datagram just now (ENOBUFS): the one
/// refusal that says to slow down. Any other is of the address or the network.
fn full(err: &std::io::Error) -> bool {
    let code = err.raw_os_error();
    err.kind() == std::io::ErrorKind::WouldBlock
        || if cfg!(any(target_os = "linux", target_os = "android")) {
            code == Some(105)
        } else if cfg!(windows) {
            code == Some(10_055)
        } else {
            code == Some(55)
        }
}

/// How long the node was away, when its last run, kept at `ran` in
/// smugglr's own files, ended longer ago than the sunset (the graveyard
/// setting); `None` on a first run or a short absence.
fn away(settings: &Settings, ran: &str) -> Result<Option<u64>, Error> {
    let last = settings
        .store
        .read(ran)?
        .and_then(|text| text.trim().parse::<u64>().ok());
    Ok(last
        .map(|last| now().saturating_sub(last))
        .filter(|away| *away > settings.graveyard))
}

/// What a node back from past the sunset prints: how long it was away, and
/// how to catch up (FR-SMUGGLR-078 rev 22).
fn catch_up(away: u64, settings: &Settings, place: &str) -> String {
    format!(
        "smugglr mesh: this node has been away {}, longer than the sunset ({}); \
         changes made meanwhile may not reach it. Catch up with: smugglr stash \
         <a peer's place> <dir> --key-file <path> --node <name> --whole, then smugglr \
         retrieve {place} <dir> --key-file <path> --node {}",
        span(away),
        span(settings.graveyard),
        settings.node
    )
}

/// `seconds` as a person reads a span: days, hours, minutes or seconds.
fn span(seconds: u64) -> String {
    let (count, unit) = match seconds {
        s if s >= 86_400 => (s / 86_400, "day"),
        s if s >= 3_600 => (s / 3_600, "hour"),
        s if s >= 60 => (s / 60, "minute"),
        s => (s, "second"),
    };
    format!("{count} {unit}{}", if count == 1 { "" } else { "s" })
}

/// The address this machine's broadcasts leave from: the system picks it
/// for a socket connected toward the broadcast address, and sends nothing.
fn own_address(port: u16) -> Option<IpAddr> {
    let probe = UdpSocket::bind("0.0.0.0:0").ok()?;
    probe.set_broadcast(true).ok()?;
    probe.connect(("255.255.255.255", port)).ok()?;
    Some(probe.local_addr().ok()?.ip())
}

/// The unicast address for a peer last seen at `seen`; `None` for a peer
/// not yet seen, or in the node's own socket group (on this machine, one of
/// `own` or loopback, at the node's `port`), which is sent to by broadcast.
fn unicast(seen: Option<&SocketAddr>, own: &BTreeSet<IpAddr>, port: u16) -> Option<SocketAddr> {
    let seen = *seen?;
    let ip = seen.ip();
    let shares = seen.port() == port && (ip.is_loopback() || own.contains(&ip));
    (!shares).then_some(seen)
}

/// Now, in seconds since the Unix epoch.
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

/// A random wait of 2 to 4 seconds before an echo.
fn echo_wait() -> Duration {
    Duration::from_millis(2_000 + u64::from(OsRng.next_u32() % 2_001))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use smugglr_core::change::{Change, Op, op};
    use smugglr_core::envelope::{Envelope, VERSION};
    use smugglr_core::plan::SyncMode;
    use smugglr_core::row_hash::row_hash;
    use smugglr_core::shape::{Column, Stamp};
    use smugglr_core::steering::Steering;
    use smugglr_place::LocalFile;

    use super::{
        LARGEST, Node, Record, SAY_SILENCE, SILENCE, left_as_they_are, sealing, silence_due,
        silence_line, span, unicast,
    };
    use crate::wire::{Message, open};
    use crate::{K, Settings};

    #[test]
    fn a_peer_is_named_after_the_silence_and_then_only_at_a_slow_rate() {
        let second = Duration::from_secs(1);
        assert!(!silence_due(SILENCE.saturating_sub(second), None));
        assert!(silence_due(SILENCE, None));
        assert!(!silence_due(
            SILENCE * 2,
            Some(SAY_SILENCE.saturating_sub(second))
        ));
        assert!(silence_due(SILENCE * 2, Some(SAY_SILENCE)));
    }

    #[test]
    fn the_silence_line_names_the_peer_how_long_and_how_many() {
        let hour = Duration::from_secs(3_600);
        assert_eq!(
            silence_line("rzr", hour * 32, 32, Some(Duration::from_secs(4))),
            "smugglr mesh: rzr has acknowledged nothing for 1 day; 32 changes owed to it, last heard 4 seconds ago"
        );
        assert_eq!(
            silence_line("rzr", hour, 1, None),
            "smugglr mesh: rzr has acknowledged nothing for 1 hour; 1 change owed to it, not heard since this node started"
        );
    }

    #[test]
    fn a_span_reads_in_its_largest_whole_unit() {
        assert_eq!(span(3 * 86_400 + 5), "3 days");
        assert_eq!(span(12 * 3_600), "12 hours");
        assert_eq!(span(60), "1 minute");
        assert_eq!(span(4), "4 seconds");
    }

    const LAPTOP: IpAddr = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 7));

    #[test]
    fn a_peer_elsewhere_is_sent_to_at_the_address_its_datagrams_came_from() {
        let desktop = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 20)), 31337);
        assert_eq!(
            unicast(Some(&desktop), &BTreeSet::from([LAPTOP]), 31337),
            Some(desktop)
        );
    }

    #[test]
    fn a_peer_on_this_machine_at_another_port_is_sent_to_unicast() {
        let beside = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 40000);
        assert_eq!(
            unicast(Some(&beside), &BTreeSet::from([LAPTOP]), 31337),
            Some(beside)
        );
    }

    #[test]
    fn a_peer_sharing_the_port_on_this_machine_or_not_yet_seen_is_sent_to_by_broadcast() {
        let own = BTreeSet::from([LAPTOP]);
        assert_eq!(
            unicast(Some(&SocketAddr::new(LAPTOP, 31337)), &own, 31337),
            None
        );
        let loopback = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 31337);
        assert_eq!(unicast(Some(&loopback), &own, 31337), None);
        assert_eq!(unicast(None, &own, 31337), None);
    }

    type Tried<T = ()> = Result<T, Box<dyn std::error::Error>>;

    const KEY: [u8; 32] = [7; 32];

    /// A node's database and settings, in a folder of its own.
    fn made(name: &str, backpressure: u64) -> Tried<(LocalFile, Settings, std::path::PathBuf)> {
        let dir =
            std::env::temp_dir().join(format!("smugglr-mesh-node-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("node.db");
        rusqlite::Connection::open(&path)?
            .execute_batch("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)")?;
        let settings = Settings {
            store: Arc::new(smugglr_memory::Files::new(dir.join("kept"))),
            keys: vec![KEY],
            node: "here".to_owned(),
            port: 0,
            graveyard: 600,
            sync_mode: SyncMode::Stop,
            steering: Steering::default(),
            two_jz_gte: false,
            ignore: Vec::new(),
            k: K,
            backpressure,
            mesh_wire: 8_000_000,
            stash_max: 64_000_000,
            peers: Vec::new(),
            max_value: u64::MAX,
        };
        Ok((LocalFile::open(&path)?, settings, path))
    }

    fn change(n: u8) -> Envelope {
        Envelope {
            v: VERSION,
            node: "here".to_owned(),
            change: Change {
                op: Op::Up,
                table: "notes".to_owned(),
                key: vec![n.to_string()],
                from: None,
                to: Some([n; 16]),
                values: Vec::new(),
            },
            targets: Vec::new(),
            sunset: u64::MAX,
            txn: None,
            key_id: "key".to_owned(),
            stamp: Stamp([0; 16]),
            signature: [n; 32],
        }
    }

    /// Another node, as this one sees it: a name and a socket.
    struct Peer(&'static str, UdpSocket);

    impl Peer {
        /// A peer `node` has heard.
        fn heard(node: &mut Node, name: &'static str) -> Tried<Self> {
            let socket = UdpSocket::bind("127.0.0.1:0")?;
            let from = socket.local_addr()?;
            let sender = name.to_owned();
            node.hear(Message::Announce { sender }, from, &mut Vec::new());
            Ok(Self(name, socket))
        }

        fn acks(&self, node: &mut Node, changes: impl IntoIterator<Item = u8>) -> Tried {
            let ack = Message::Ack {
                sender: self.0.to_owned(),
                maker: "here".to_owned(),
                changes: changes.into_iter().map(|n| [n; 32]).collect(),
            };
            node.hear(ack, self.1.local_addr()?, &mut Vec::new());
            Ok(())
        }

        /// The `count` changes sent to it, each with whether it came as a
        /// resend, and that no more came.
        fn got(&self, count: usize) -> Tried<Vec<(u8, bool)>> {
            let mut buffer = [0; 2_048];
            let mut got = Vec::new();
            loop {
                // Long for what must come; what more was sent is here by then.
                let wait = if got.len() < count { 10_000 } else { 50 };
                self.1.set_read_timeout(Some(Duration::from_millis(wait)))?;
                let Ok(len) = self.1.recv(&mut buffer) else {
                    return Ok(got);
                };
                if let Some((
                    Message::Change {
                        envelope, resend, ..
                    },
                    _,
                )) = open(&buffer[..len], &[sealing(&KEY)])
                {
                    got.push((envelope.signature[0], resend));
                }
            }
        }
    }

    /// FR-SMUGGLR-078 rev 20: broadcast finds peers, unicast talks to them.
    #[test]
    fn a_first_copy_goes_to_each_peer_once_at_its_own_address() -> Tried {
        let (mut place, settings, _) = made("first-copies", 6_000_000)?;
        let mut node = Node::new(&mut place, &settings, Arc::new(Mutex::new(Vec::new())))?;
        let peers = [Peer::heard(&mut node, "a")?, Peer::heard(&mut node, "b")?];
        node.outbox.add(&[change(1), change(2)], &node.peers)?;
        node.send_due()?;
        for peer in &peers {
            assert_eq!(peer.got(2)?, [(1, false), (2, false)], "{}", peer.0);
        }
        Ok(())
    }

    /// The time given is that of the first sends, so no wait has passed: what
    /// is resent is resent for being skipped, and for nothing else.
    #[test]
    fn a_copy_a_peer_skipped_is_resent_to_it_at_once() -> Tried {
        let (mut place, settings, _) = made("skipped", 6_000_000)?;
        let mut node = Node::new(&mut place, &settings, Arc::new(Mutex::new(Vec::new())))?;
        let (skips, holds) = (Peer::heard(&mut node, "a")?, Peer::heard(&mut node, "b")?);
        let changes: Vec<Envelope> = (1..=5).map(change).collect();
        node.outbox.add(&changes, &node.peers)?;
        let sent = Instant::now();
        node.send_due()?;
        for peer in [&skips, &holds] {
            assert_eq!(peer.got(5)?.len(), 5);
        }
        assert_eq!(node.resend_due(sent, 10)?, Some((0, 0)));
        skips.acks(&mut node, 2..=5)?;
        holds.acks(&mut node, 1..=5)?;
        assert_eq!(node.resend_due(sent, 10)?, Some((1, 1)));
        assert_eq!(skips.got(1)?, [(1, true)]);
        assert_eq!(holds.got(0)?, []);
        Ok(())
    }

    #[test]
    fn while_first_copies_go_resends_take_a_quarter_at_most() -> Tried {
        let (mut place, settings, _) = made("quarter", 6_000_000)?;
        let mut node = Node::new(&mut place, &settings, Arc::new(Mutex::new(Vec::new())))?;
        let peer = Peer::heard(&mut node, "a")?;
        let changes: Vec<Envelope> = (1..=100).map(change).collect();
        node.outbox.add(&changes, &node.peers)?;
        // Of the 32 the first window holds, the peer has only the last four.
        node.send_due()?;
        peer.acks(&mut node, 29..=32)?;
        let unsent = node.outbox.unsent();
        node.send_due()?;
        assert!(node.outbox.unsent() < unsent, "first copies went");
        let (sent, resent) = (node.sent.get(), node.resent.get());
        assert!(resent > 0 && resent * 4 <= sent, "{resent} of {sent}");
        Ok(())
    }

    /// The three before the one it has may only be out of order, and are
    /// resent too on a machine that stalls long enough here: not looked at.
    #[test]
    fn once_first_copies_have_gone_every_skipped_one_is_resent_at_once() -> Tried {
        let (mut place, settings, _) = made("last", 6_000_000)?;
        let mut node = Node::new(&mut place, &settings, Arc::new(Mutex::new(Vec::new())))?;
        let peer = Peer::heard(&mut node, "a")?;
        let changes: Vec<Envelope> = (1..=32).map(change).collect();
        node.outbox.add(&changes, &node.peers)?;
        node.send_due()?;
        assert_eq!(peer.got(32)?.len(), 32);
        peer.acks(&mut node, [32])?;
        node.send_due()?;
        let skipped: Vec<(u8, bool)> = (1..=28).map(|n| (n, true)).collect();
        let mut got = peer.got(28)?;
        got.retain(|(n, _)| *n <= 28);
        got.sort_unstable();
        assert_eq!(got, skipped);
        Ok(())
    }

    /// So a burst's last changes still have changes sent after them, which
    /// show a peer has skipped one.
    #[test]
    fn a_full_outbox_takes_more_in_before_first_copies_run_out() -> Tried {
        let (mut place, settings, path) = made("refill", 2_000_000)?;
        let mut node = Node::new(&mut place, &settings, Arc::new(Mutex::new(Vec::new())))?;
        node.peers.insert("a".to_owned());
        rusqlite::Connection::open(&path)?.execute_batch(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 10000) \
             INSERT INTO notes SELECT i, 'row ' || i FROM n",
        )?;
        node.look(&mut place)?;
        assert!(node.scan_full, "more rows than the outbox holds");
        // All but 900 have gone, fewer than the window holds, and the peer
        // has the first 1,000.
        node.window.size = LARGEST;
        let gone = node.outbox.first_sends(node.outbox.unsent() - 900)?;
        for envelope in &gone[..1_000] {
            node.outbox.ack(&envelope.signature, "a");
        }
        node.outbox.prune(0)?;
        assert!(node.outbox.bytes() > settings.backpressure / 2);
        node.look(&mut place)?;
        assert!(node.outbox.unsent() > 900, "{}", node.outbox.unsent());
        Ok(())
    }

    /// One turn of `node`, past the wait for its name.
    fn turn(node: &mut Node, place: &mut LocalFile) -> Tried {
        node.joining_until = Instant::now();
        let (_tx, rx) = std::sync::mpsc::channel();
        Ok(node.turn(place, &rx)?)
    }

    /// #772: it forgot who slept while it was started again, and never owed
    /// them what it wrote next.
    #[test]
    fn a_node_started_again_owes_its_changes_to_a_peer_not_heard_since() -> Tried {
        let (mut place, settings, _) = made("started-again", 6_000_000)?;
        let named = || Arc::new(Mutex::new(Vec::new()));
        let mut node = Node::new(&mut place, &settings, named())?;
        assert!(node.peers.is_empty(), "nobody is known at first");
        let awake = Peer::heard(&mut node, "a")?;
        node.outbox.add(&[change(1)], &node.peers)?;
        let asleep = Peer::heard(&mut node, "b")?;
        turn(&mut node, &mut place)?;
        asleep.got(1)?;
        drop(node);

        let mut node = Node::new(&mut place, &settings, named())?;
        node.outbox.add(&[change(2)], &node.peers)?;
        node.send_due()?;
        // At its own address: a network may refuse a broadcast.
        assert_eq!(asleep.got(2)?, [(1, false), (2, false)]);
        awake.acks(&mut node, 1..=2)?;
        node.outbox.prune(0)?;
        assert!(node.outbox.owes(&[1; 32], "b") && node.outbox.owes(&[2; 32], "b"));

        // Taken off the mesh, it stays off when the node starts again.
        let remove = Message::Remove {
            sender: "smugglr mesh remove".to_owned(),
            node: "b".to_owned(),
        };
        node.hear(remove, awake.1.local_addr()?, &mut Vec::new());
        turn(&mut node, &mut place)?;
        drop(node);
        let node = Node::new(&mut place, &settings, named())?;
        assert_eq!(node.peers, BTreeSet::from(["a".to_owned()]));
        Ok(())
    }

    /// A peer heard for the first time is owed what is still owed then, and
    /// is so when the node starts again, though every other has it by now;
    /// and not what was settled before, which may be a row since deleted.
    #[test]
    fn a_peer_first_heard_late_is_owed_after_a_restart_what_it_was_before() -> Tried {
        let (mut place, settings, _) = made("late", 6_000_000)?;
        let named = || Arc::new(Mutex::new(Vec::new()));
        let mut node = Node::new(&mut place, &settings, named())?;
        let awake = Peer::heard(&mut node, "a")?;
        node.outbox.add(&[change(1), change(2)], &node.peers)?;
        node.send_due()?;
        awake.acks(&mut node, [1])?;
        Peer::heard(&mut node, "b")?;
        turn(&mut node, &mut place)?;
        awake.acks(&mut node, [2])?;
        node.outbox.prune(0)?;
        assert!(node.outbox.owes(&[2; 32], "b"));
        for again in 1..=2 {
            drop(node);
            node = Node::new(&mut place, &settings, named())?;
            assert!(node.outbox.owes(&[2; 32], "b"), "start {again}");
            assert!(!node.outbox.owes(&[1; 32], "b"), "start {again}");
        }
        Ok(())
    }

    /// An IPv6 address is refused by every system to a node's IPv4 socket,
    /// before anything is sent. Port 0 is not, by Windows.
    #[test]
    fn a_peer_whose_address_is_refused_keeps_nothing_from_the_others() -> Tried {
        let (mut place, settings, _) = made("refused", 6_000_000)?;
        let mut node = Node::new(&mut place, &settings, Arc::new(Mutex::new(Vec::new())))?;
        let nowhere = SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 1], 9));
        assert!(node.socket.send_to(b"x", nowhere).is_err());
        let awake = Peer::heard(&mut node, "b")?;
        node.addresses.insert("a".to_owned(), nowhere);
        node.peers.insert("a".to_owned());
        node.outbox.add(&[change(1), change(2)], &node.peers)?;
        let sent = Instant::now();
        node.send_due()?;
        assert_eq!(awake.got(2)?, [(1, false), (2, false)]);
        assert!(node.outbox.owes(&[1; 32], "a") && node.outbox.owes(&[2; 32], "a"));
        // So with a resend that is due to both.
        let due = sent + Duration::from_secs(3_600);
        node.resend_due(due, 10)?;
        assert_eq!(awake.got(2)?, [(1, true), (2, true)]);
        assert!(node.window.cut.is_none(), "no buffer was full");
        // Refused by all, as with no network, a change waits to go first.
        node.peers.remove("b");
        node.outbox.add(&[change(3)], &node.peers)?;
        node.send_due()?;
        assert_eq!(node.outbox.unsent(), 1);
        assert!(node.window.cut.is_none(), "no buffer was full");
        Ok(())
    }

    /// A signed change of note 1 from `from` to `to`, made on another node.
    fn theirs(node: &Node, from: Option<&str>, to: Option<&str>) -> Envelope {
        let row = |body: &str| vec!["1".to_owned(), format!("'{body}'")];
        let hash = |body: &str| {
            let row = row(body);
            smugglr_core::row_hash::row_hash(&[&row[0], &row[1]])
        };
        let (from, to, values) = (from.map(hash), to.map(hash), to.map(row));
        let mut envelope = change(1);
        envelope.node = "a".to_owned();
        envelope.key_id = smugglr_multi::key_id(&node.sign[0]);
        envelope.stamp = node
            .local
            .table("notes")
            .map_or(Stamp([0; 16]), crate::local::stamp);
        envelope.change.op = smugglr_core::change::op(from, to);
        (envelope.change.from, envelope.change.to) = (from, to);
        envelope.change.values = values.unwrap_or_default();
        envelope.sign(&node.sign[0]);
        envelope
    }

    /// `node` hears `envelopes` from their maker, and applies what joins.
    fn hears(node: &mut Node, place: &mut LocalFile, envelopes: &[&Envelope]) -> Tried {
        let mut batch = Vec::new();
        for envelope in envelopes {
            let message = Message::Change {
                sender: "a".to_owned(),
                envelope: Box::new((*envelope).clone()),
                resend: true,
            };
            node.hear(message, "127.0.0.1:9".parse()?, &mut batch);
        }
        if !batch.is_empty() {
            node.apply(place, batch)?;
        }
        Ok(())
    }

    /// The bodies of the rows a node holds, and the changes it owes.
    type HeldAndOwed = (Vec<String>, Vec<(Op, Vec<String>)>);

    /// What a late copy finds: a note another node added, which that node then
    /// edited, or the app here when the edit is `own`; the app changed it with
    /// `sql` since; and the node was started again, so it has not looked and no
    /// longer knows what it has heard. The rows, and the changes owed, after
    /// `late`, one of the two, arrives and the node looks.
    fn after_a_late_copy(name: &str, (sql, own): (&str, bool), late: usize) -> Tried<HeldAndOwed> {
        let (mut place, mut settings, path) = made(name, 6_000_000)?;
        // The body says which copy is further on.
        settings.sync_mode = SyncMode::Last;
        settings.steering.all = Some("body".to_owned());
        let named = || Arc::new(Mutex::new(Vec::new()));
        let mut node = Node::new(&mut place, &settings, named())?;
        let copies = [
            theirs(&node, None, Some("2026-01-01")),
            theirs(&node, Some("2026-01-01"), Some("2026-01-03")),
        ];
        let app = rusqlite::Connection::open(&path)?;
        hears(&mut node, &mut place, &[&copies[0]])?;
        if own {
            app.execute_batch("UPDATE notes SET body = '2026-01-03'")?;
            node.look(&mut place)?;
        } else {
            hears(&mut node, &mut place, &[&copies[1]])?;
        }
        app.execute_batch(sql)?;
        drop(node);
        let mut node = Node::new(&mut place, &settings, named())?;
        hears(&mut node, &mut place, &[&copies[late]])?;
        node.look(&mut place)?;
        assert_eq!(node.waiting.len(), 0, "decided right after the look");
        let held = app
            .prepare("SELECT body FROM notes")?
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        let owed = node.outbox.owed_changes(None)?;
        let owed = owed.into_iter().map(|e| (e.change.op, e.change.values));
        Ok((held, owed.collect()))
    }

    /// The five steps of #790.
    #[test]
    fn a_late_insert_does_not_bring_back_a_row_deleted_and_not_yet_noticed() -> Tried {
        for own in [false, true] {
            let deleted = ("DELETE FROM notes", own);
            let (held, owed) = after_a_late_copy(&format!("late-insert-{own}"), deleted, 0)?;
            assert_eq!(held, Vec::<String>::new(), "its own edit: {own}");
            // Its own edit is still owed too, as nobody has acknowledged it.
            assert!(owed.contains(&(Op::Down, Vec::new())), "{owed:?}");
        }
        Ok(())
    }

    #[test]
    fn a_late_copy_does_not_take_the_place_of_an_edit_not_yet_noticed() -> Tried {
        let edit = "UPDATE notes SET body = '2026-01-02'";
        let (held, owed) = after_a_late_copy("late-edit", (edit, false), 1)?;
        assert_eq!(held, ["2026-01-02"]);
        let row = vec!["1".to_owned(), "'2026-01-02'".to_owned()];
        assert_eq!(owed, [(Op::Upsert, row)]);
        Ok(())
    }

    fn nobody() -> Arc<Mutex<Vec<SocketAddr>>> {
        Arc::new(Mutex::new(Vec::new()))
    }

    /// Runs `sql` as another program does.
    fn write(path: &std::path::Path, sql: &str) -> Tried {
        Ok(rusqlite::Connection::open(path)?.execute_batch(sql)?)
    }

    /// The notes at `path`, each as `id body`.
    fn notes(path: &std::path::Path) -> Tried<Vec<String>> {
        let connection = rusqlite::Connection::open(path)?;
        let mut rows = connection.prepare("SELECT id || ' ' || body FROM notes ORDER BY id")?;
        let rows = rows.query_map([], |row| row.get(0))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    fn hashed(id: u8, body: &str) -> [u8; 16] {
        row_hash(&[&id.to_string(), &format!("'{body}'")])
    }

    /// Note `id` going from one body to another, made by a third node.
    fn third(node: &Node, id: u8, from: Option<&str>, to: Option<&str>) -> Tried<Envelope> {
        let mut envelope = change(id);
        let hash = |body: Option<&str>| body.map(|body| hashed(id, body));
        envelope.node = "third".to_owned();
        envelope.change.op = op(hash(from), hash(to));
        envelope.change.from = hash(from);
        envelope.change.to = hash(to);
        envelope.change.values =
            to.map_or_else(Vec::new, |body| vec![id.to_string(), format!("'{body}'")]);
        let table = node.local.table("notes").ok_or("no notes")?;
        let columns = table.columns.iter().zip(&table.types);
        let columns: Vec<Column> = columns
            .map(|(name, kind)| Column {
                name: name.clone(),
                kind: kind.clone(),
            })
            .collect();
        envelope.stamp = Stamp::of(&columns);
        envelope.key_id = smugglr_multi::key_id(&node.sign[0]);
        envelope.sunset = super::now() + 600;
        envelope.sign(&node.sign[0]);
        Ok(envelope)
    }

    /// A stash of a node whose database held the notes `base` writes when it
    /// started, and that then ran `sql`.
    fn stash_of(name: &str, base: &str, sql: &str) -> Tried<Vec<u8>> {
        let (mut place, settings, path) = made(name, 6_000_000)?;
        write(&path, base)?;
        let node = Node::new(&mut place, &settings, nobody())?;
        write(&path, sql)?;
        Ok(node.make_stash(&mut place)?)
    }

    /// #788: a stash made before its giver had what a third node wrote took
    /// it away here, or put back what it deleted.
    #[test]
    fn a_stash_takes_nothing_back_to_before_a_change_applied_here() -> Tried {
        let (mut place, settings, path) = made("behind", 6_000_000)?;
        let base = "INSERT INTO notes VALUES (1, 'a'), (2, 'a'), (3, 'a')";
        write(&path, base)?;
        let mut node = Node::new(&mut place, &settings, nobody())?;
        for (id, from, to) in [
            (1, Some("a"), None),
            (2, Some("a"), Some("b")),
            (2, Some("b"), Some("c")),
            (4, None, Some("new")),
        ] {
            let change = third(&node, id, from, to)?;
            node.apply(&mut place, vec![("third".to_owned(), change)])?;
        }
        let here = ["2 c", "3 a", "4 new"];
        assert_eq!(notes(&path)?, here);
        // Its copy of the second note is itself an edit, of one older still.
        let older = "INSERT INTO notes VALUES (1, 'a'), (2, 'z'), (3, 'a')";
        let edit = "UPDATE notes SET body = 'a' WHERE id = 2";
        let older = stash_of("behind-giver", older, edit)?;
        node.take_stash(&mut place, &older, "giver")?;
        assert_eq!(notes(&path)?, here);
        // One that is ahead of what was applied here is taken.
        let base = "INSERT INTO notes VALUES (2, 'c'), (3, 'a'), (4, 'new')";
        let newer = "UPDATE notes SET body = 'd' WHERE id = 2;
                     UPDATE notes SET body = 'b' WHERE id = 3; INSERT INTO notes VALUES (5, 'x')";
        let newer = stash_of("ahead-giver", base, newer)?;
        node.take_stash(&mut place, &newer, "giver")?;
        assert_eq!(notes(&path)?, ["2 d", "3 b", "4 new", "5 x"]);
        // A stash made here tells what a copy taken was made from.
        let next = String::from_utf8(node.make_stash(&mut place)?)?;
        let next = smugglr_multi::Blob::from_json(&next).ok_or("not a blob")?;
        let third = next.changes.iter().find(|copy| copy.change.key == ["3"]);
        assert_eq!(third.ok_or("no 3")?.change.from, Some(hashed(3, "a")));
        Ok(())
    }

    /// The giver made its stash, and only then had the node's own change, and
    /// acknowledged it: nobody is owed it when the stash is taken.
    #[test]
    fn a_stash_takes_nothing_back_to_before_a_change_its_giver_has_since_had() -> Tried {
        let (mut place, settings, path) = made("since", 6_000_000)?;
        write(&path, "INSERT INTO notes VALUES (1, 'a'), (2, 'a')")?;
        let mut node = Node::new(&mut place, &settings, nobody())?;
        node.peers.insert("giver".to_owned());
        let older = stash_of(
            "since-giver",
            "INSERT INTO notes VALUES (1, 'a'), (2, 'a')",
            "",
        )?;
        let sql = "INSERT INTO notes VALUES (3, 'new'); DELETE FROM notes WHERE id = 1;
                   UPDATE notes SET body = 'b' WHERE id = 2";
        write(&path, sql)?;
        node.look(&mut place)?;
        for envelope in node.outbox.owed_changes(None)? {
            node.outbox.ack(&envelope.signature, "giver");
        }
        node.outbox.prune(0)?;
        assert_eq!(node.outbox.owed_changes(None)?.len(), 0);
        node.take_stash(&mut place, &older, "giver")?;
        assert_eq!(notes(&path)?, ["2 b", "3 new"]);
        Ok(())
    }

    /// Only a node back from past the sunset takes a row its stash lacks for
    /// one deleted elsewhere, and only of its first.
    #[test]
    fn a_row_a_stash_lacks_goes_only_from_a_node_that_was_away() -> Tried {
        let (mut place, settings, path) = made("lacks", 6_000_000)?;
        write(&path, "INSERT INTO notes VALUES (1, 'a'), (2, 'a')")?;
        let one = "INSERT INTO notes VALUES (2, 'z')";
        let lacks = stash_of("lacks-giver", one, "UPDATE notes SET body = 'a'")?;
        let mut node = Node::new(&mut place, &settings, nobody())?;
        node.take_stash(&mut place, &lacks, "giver")?;
        assert_eq!(notes(&path)?, ["1 a", "2 a"]);
        settings.store.replace(&node.ran, "1")?;
        drop(node);
        let mut node = Node::new(&mut place, &settings, nobody())?;
        node.take_stash(&mut place, &lacks, "giver")?;
        assert_eq!(notes(&path)?, ["2 a"]);
        let empty = stash_of("lacks-all", "", "")?;
        node.take_stash(&mut place, &empty, "giver")?;
        assert_eq!(notes(&path)?, ["2 a"]);
        Ok(())
    }

    #[test]
    fn each_row_a_stash_left_as_it_is_is_named() {
        let stopped = smugglr_core::record::Table::Stopped {
            rows: vec![smugglr_core::record::Key(vec!["'1'".to_owned()])],
            not_read_back: Vec::new(),
            moved: None,
            why: String::new(),
        };
        let tables = [("notes".to_owned(), stopped)].into();
        let mut record = Record::new(tables, BTreeSet::new(), false, None);
        let reason = smugglr_core::record::Reason::Graveyard;
        record.dropped = vec![smugglr_core::record::Dropped::new(&change(2), reason)];
        let named = left_as_they_are(&record, "b");
        assert!(
            named[0].starts_with("smugglr mesh: stopped notes [\"'1'\"]: "),
            "{named:?}"
        );
        assert!(
            named[1].starts_with("smugglr mesh: dropped a change to notes [\"2\"] "),
            "{named:?}"
        );
        assert_eq!(named.len(), 2);
    }

    /// One row both changed stops, and the others are taken: they are not the
    /// node's own changes, and it does not ask for another stash.
    #[test]
    fn a_stash_with_a_conflict_in_it_is_taken_all_the_same() -> Tried {
        let (mut place, settings, path) = made("conflict", 6_000_000)?;
        let base = "INSERT INTO notes VALUES (1, 'a'), (2, 'a')";
        write(&path, base)?;
        let mut node = Node::new(&mut place, &settings, nobody())?;
        node.peers.insert("giver".to_owned());
        node.stashes.wants = true;
        write(&path, "UPDATE notes SET body = 'mine' WHERE id = 1")?;
        let theirs = "UPDATE notes SET body = 'theirs' WHERE id = 1;
                      UPDATE notes SET body = 'b' WHERE id = 2; INSERT INTO notes VALUES (3, 'new')";
        let theirs = stash_of("conflict-giver", base, theirs)?;
        node.take_stash(&mut place, &theirs, "giver")?;
        assert_eq!(notes(&path)?, ["1 mine", "2 b", "3 new"]);
        assert!(!node.stashes.wants, "it was taken");
        node.look(&mut place)?;
        let made = node.outbox.owed_changes(None)?;
        let made: Vec<_> = made.iter().map(|e| e.change.key.concat()).collect();
        assert_eq!(made, ["1"]);
        Ok(())
    }
}
