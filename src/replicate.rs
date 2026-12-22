//! Replicator streams (plans/replicator.md): a publisher sends a live stream once to a relay, and
//! the relay copies it to every subscriber. Frames are encrypted end to end with a key only the
//! ticket carries; a slow subscriber loses its oldest frames instead of slowing anyone down.
//!
//! Wire, on `/libp2p-rtc/replicate/1`: messages of `u8 kind, u32 len` (big-endian) and `len`
//! bytes. The first message is `CREATE id` (publisher) or `SUBSCRIBE id` (subscriber), with a
//! 16-byte id; the relay answers `OK` or `ERROR reason`. Then the publisher sends `DATA`, the
//! relay forwards it to subscribers, and ends them with `END` once the publisher closes. `PAY`
//! (either way from the relay) means "out of credit": frames are dropped until the peer pays
//! with [`Node::buy_credit`]. A publisher that stays out of credit for
//! [`ReplicateLimits::unpaid_grace`] gets `ERROR unpaid` and the stream closes; its subscribers'
//! streams there close without `END`, so they try the ticket's other relays, and the publisher
//! moves to another relay. `JOINED peer` and `LEFT peer` tell the publisher who subscribes;
//! publishers that predate them ignore them.
//!
//! `/libp2p-rtc/replicate/2` is the same plus `HEADER`: a frame the relay keeps and sends each new
//! subscriber first (and current ones when it changes), and `MIRROR id relay-addrs`: the publisher asks a relay to subscribe to its
//! stream on another relay and copy it, so a stream reaches more subscribers than one relay
//! takes. Relays serve both; peers try `/2` first, and relays send `HEADER` only to `/2`
//! subscribers.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use chacha20poly1305::aead::{Aead, KeyInit};
use chacha20poly1305::ChaCha20Poly1305;
use futures::io::{ReadHalf, WriteHalf};
use futures::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use libp2p::multiaddr::Protocol;
use libp2p::{Multiaddr, PeerId};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, watch, Notify};

use crate::metering::{Ledger, Terms};
use crate::{lock, rt, Error, Node, RawStream, Result, Shared, WeakNode};

pub const PROTOCOL: &str = "/libp2p-rtc/replicate/1";
/// `PROTOCOL` plus `HEADER`.
pub const PROTOCOL_2: &str = "/libp2p-rtc/replicate/2";
/// Largest `DATA` message, encryption included.
pub const MAX_FRAME: usize = 64 * 1024;
/// Nonce (`seq ‖ epoch`) and tag around each frame.
const OVERHEAD: usize = 12 + 16;
/// Largest frame an app may send.
pub const MAX_PAYLOAD: usize = MAX_FRAME - OVERHEAD;
/// Credit bought when a relay says `PAY`, at least (natively, what it says we owe if that's more);
/// what a browser may buy at once.
const PAY_BYTES: u64 = 64 * 1024 * 1024;
/// How often a relay asks again while a peer's credit stays short.
const PAY_AGAIN: Duration = Duration::from_secs(10);
/// How long a publisher leaves a relay alone after it cut the stream (`ERROR unpaid`).
const CUT_AVOID: Duration = Duration::from_secs(10 * 60);
/// The first message has to arrive this soon, and relays to answer it.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// A subscriber that reaches none of the ticket's relays for this long gives up.
const RESUBSCRIBE_TIMEOUT: Duration = Duration::from_secs(60);
/// Pause between attempts to reach a relay again.
const RETRY: Duration = Duration::from_secs(1);

const CREATE: u8 = 1;
const SUBSCRIBE: u8 = 2;
const OK: u8 = 3;
const ERROR: u8 = 4;
const DATA: u8 = 5;
const END: u8 = 6;
const PAY: u8 = 7;
/// Relay to publisher: a subscriber's PeerId, as bytes. Sent for each subscription, and for the
/// current ones when the publisher (re)creates the stream.
const JOINED: u8 = 8;
/// Relay to publisher: a subscription of this PeerId ended.
const LEFT: u8 = 9;
/// (`/2`) Publisher to relay: a sealed frame to keep and send each new subscriber first. Relay
/// to subscriber: that frame, right after `OK`, and again whenever the publisher changes it.
const HEADER: u8 = 10;
/// Headers are sealed with this bit set in `seq`, so their nonces never meet a frame's.
const HEADER_SEQ: u64 = 1 << 63;
/// (`/2`) Publisher to relay, first message: `id ‖ (u16 len ‖ multiaddr)…`, the stream and the
/// relay to copy it from. The relay subscribes there and answers `OK`, or `ERROR upstream`.
const MIRROR: u8 = 11;
/// Most mirrors a publication asks for.
pub const MAX_MIRRORS: usize = 8;
/// How often a publisher listens to its own stream through its relays by default (see
/// [`PublishOptions::canary_every`]), and for how long.
const CANARY_EVERY: Duration = Duration::from_secs(10 * 60);
pub const CANARY_FOR: Duration = Duration::from_secs(30);

type Id = [u8; 16];

/// What a relay allows; part of [`crate::RelayLimits`], and announced with it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicateLimits {
    pub max_streams: usize,
    pub max_streams_per_publisher: usize,
    pub max_subscribers: usize,
    /// One subscriber's queue: older frames are dropped beyond either.
    pub queue_frames: usize,
    pub queue_bytes: usize,
    /// All subscribers' queues together.
    pub max_queued: usize,
    /// A stream without frames for this long ends.
    pub idle: Duration,
    /// How long a stream waits for its publisher to come back after its stream broke.
    pub grace: Duration,
    /// Bytes per second to all subscribers together; `None` is unlimited.
    pub rate: Option<u64>,
    /// How long a publisher may stay out of credit (asked to pay all along) before we close its
    /// stream with `ERROR unpaid`, so it moves to another relay instead of uploading into nothing.
    #[serde(default = "unpaid_grace")]
    pub unpaid_grace: Duration,
}

fn unpaid_grace() -> Duration {
    Duration::from_secs(30)
}

impl Default for ReplicateLimits {
    fn default() -> Self {
        Self {
            max_streams: 256,
            max_streams_per_publisher: 4,
            max_subscribers: 64,
            queue_frames: 32,
            queue_bytes: 256 * 1024,
            max_queued: 64 * 1024 * 1024,
            idle: Duration::from_secs(60),
            grace: Duration::from_secs(30),
            rate: None,
            unpaid_grace: unpaid_grace(),
        }
    }
}

// --- Wire ---

fn push_msg(buf: &mut Vec<u8>, kind: u8, payload: &[u8]) {
    buf.push(kind);
    buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    buf.extend_from_slice(payload);
}

async fn write_msg(w: &mut (impl AsyncWrite + Unpin), kind: u8, payload: &[u8]) -> std::io::Result<()> {
    let mut msg = Vec::with_capacity(5 + payload.len());
    push_msg(&mut msg, kind, payload);
    w.write_all(&msg).await?;
    w.flush().await
}

/// The next message, or `None` on EOF between messages.
async fn read_msg(r: &mut (impl AsyncRead + Unpin)) -> std::io::Result<Option<(u8, Vec<u8>)>> {
    let mut head = [0u8; 5];
    let mut got = 0;
    while got < head.len() {
        match r.read(&mut head[got..]).await? {
            0 if got == 0 => return Ok(None),
            0 => return Err(std::io::ErrorKind::UnexpectedEof.into()),
            n => got += n,
        }
    }
    let len = u32::from_be_bytes(head[1..].try_into().expect("4 bytes")) as usize;
    if len > MAX_FRAME {
        return Err(std::io::Error::other(format!("replicate message of {len} bytes")));
    }
    let mut payload = vec![0u8; len];
    r.read_exact(&mut payload).await?;
    Ok(Some((head[0], payload)))
}

fn cipher(key: &[u8; 32]) -> ChaCha20Poly1305 {
    ChaCha20Poly1305::new_from_slice(key).expect("32-byte key")
}

/// `seq ‖ epoch ‖ ciphertext`: the nonce travels in clear.
fn seal(cipher: &ChaCha20Poly1305, epoch: u32, seq: u64, plaintext: &[u8]) -> Vec<u8> {
    let mut nonce = [0u8; 12];
    nonce[..8].copy_from_slice(&seq.to_be_bytes());
    nonce[8..].copy_from_slice(&epoch.to_be_bytes());
    let sealed = cipher.encrypt(&nonce.into(), plaintext).expect("encrypting into a Vec");
    [&nonce[..], &sealed].concat()
}

/// `(epoch, seq, plaintext)`, or `None` if the frame wasn't sealed with this key.
fn open(cipher: &ChaCha20Poly1305, frame: &[u8]) -> Option<(u32, u64, Vec<u8>)> {
    let nonce: [u8; 12] = frame.get(..12)?.try_into().ok()?;
    let plaintext = cipher.decrypt(&nonce.into(), &frame[12..]).ok()?;
    let seq = u64::from_be_bytes(nonce[..8].try_into().ok()?);
    let epoch = u32::from_be_bytes(nonce[8..].try_into().ok()?);
    Some((epoch, seq, plaintext))
}

fn random<const N: usize>() -> [u8; N] {
    let mut bytes = [0u8; N];
    getrandom::fill(&mut bytes).expect("OS randomness");
    bytes
}

// --- Tickets ---

/// What a subscriber needs: the stream, its key and the relays it's on. Share it like a hint;
/// whoever has it can listen.
#[derive(Clone, PartialEq, Eq)]
pub struct Ticket {
    pub publisher: PeerId,
    pub id: [u8; 16],
    pub key: [u8; 32],
    /// Relay addresses, each ending in `/p2p/<relay id>`.
    pub relays: Vec<Multiaddr>,
}

impl std::fmt::Debug for Ticket {
    // The key stays out of logs.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ticket").field("publisher", &self.publisher).field("relays", &self.relays).finish_non_exhaustive()
    }
}

#[derive(Serialize, Deserialize)]
struct WireTicket {
    p: String,
    i: String,
    k: String,
    r: Vec<String>,
}

const TICKET_PREFIX: &str = "rts1.";

impl Ticket {
    pub fn encode(&self) -> String {
        use data_encoding::{BASE64URL_NOPAD, HEXLOWER};
        let wire = WireTicket {
            p: self.publisher.to_string(),
            i: HEXLOWER.encode(&self.id),
            k: HEXLOWER.encode(&self.key),
            r: self.relays.iter().map(|a| a.to_string()).collect(),
        };
        format!("{TICKET_PREFIX}{}", BASE64URL_NOPAD.encode(&serde_json::to_vec(&wire).expect("tickets serialize")))
    }

    pub fn decode(s: &str) -> Result<Ticket> {
        use data_encoding::{BASE64URL_NOPAD, HEXLOWER};
        let bad = |why: &str| Error::BadTicket(why.into());
        let body = s.trim().strip_prefix(TICKET_PREFIX).ok_or_else(|| bad("not an rts1 ticket"))?;
        let json = BASE64URL_NOPAD.decode(body.as_bytes()).map_err(|_| bad("not base64url"))?;
        let wire: WireTicket = serde_json::from_slice(&json).map_err(|e| bad(&e.to_string()))?;
        let hex = |s: &str| HEXLOWER.decode(s.as_bytes()).map_err(|_| bad("not hex"));
        let ticket = Ticket {
            publisher: wire.p.parse().map_err(|_| bad("bad publisher"))?,
            id: hex(&wire.i)?.try_into().map_err(|_| bad("id isn't 16 bytes"))?,
            key: hex(&wire.k)?.try_into().map_err(|_| bad("key isn't 32 bytes"))?,
            relays: wire.r.iter().map(|a| a.parse()).collect::<std::result::Result<_, _>>().map_err(|_| bad("bad relay address"))?,
        };
        if relays_of(&ticket.relays).is_empty() {
            return Err(bad("no relay addresses ending in /p2p/<relay>"));
        }
        Ok(ticket)
    }
}

/// Addresses grouped by relay, in order of first appearance.
fn relays_of(addrs: &[Multiaddr]) -> Vec<(PeerId, Vec<Multiaddr>)> {
    let mut relays: Vec<(PeerId, Vec<Multiaddr>)> = Vec::new();
    for addr in addrs {
        let Some(Protocol::P2p(relay)) = addr.iter().last() else { continue };
        match relays.iter_mut().find(|(r, _)| *r == relay) {
            Some((_, list)) => list.push(addr.clone()),
            None => relays.push((relay, vec![addr.clone()])),
        }
    }
    relays
}

fn with_p2p(addr: &Multiaddr, peer: PeerId) -> Multiaddr {
    match addr.iter().last() {
        Some(Protocol::P2p(_)) => addr.clone(),
        _ => addr.clone().with(Protocol::P2p(peer)),
    }
}

// --- Relay side ---

/// One subscriber's frames, waiting to be written.
struct Queue {
    peer: PeerId,
    /// It speaks `/2`: it gets `HEADER`s.
    v2: bool,
    state: Mutex<QueueState>,
    notify: Notify,
}

#[derive(Default)]
struct QueueState {
    /// `DATA` or `HEADER`, and the sealed frame.
    frames: VecDeque<(u8, Arc<[u8]>)>,
    bytes: usize,
    ended: bool,
    /// The stream went away here without ending: close without `END`, so the subscriber tries
    /// the ticket's other relays.
    broken: bool,
}

/// Where a room's publisher stands. A room that ends (`END`) or is cut is removed: no state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// Its stream is up and its frames go out.
    Live,
    /// Its frames are dropped for want of credit, since then; past `unpaid_grace` it's cut.
    Unpaid { since: rt::Instant },
    /// Its stream broke then; past `grace` the room ends.
    Away { since: rt::Instant },
}

/// What [`Hub::frame`] did with a publisher's frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    Forwarded,
    /// Out of credit: dropped, the stream goes on for now.
    Dropped,
    /// Out of credit too long: `ERROR unpaid` is queued for the publisher and the room is gone.
    Cut,
    /// Not this stream's room any more (taken over, or ended): stop reading.
    Stop,
}

/// How a publisher opens a room.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Opening {
    /// `CREATE`: a new room, or its own room taken over again.
    Create,
    /// `MIRROR`: a new room only.
    Mirror,
}

struct Room {
    publisher: PeerId,
    /// Bumped when the publisher takes the stream over again; the old reader stops.
    generation: u64,
    phase: Phase,
    last_frame: rt::Instant,
    subscribers: Vec<Arc<Queue>>,
    /// Messages for the publisher's current stream (`JOINED`, `LEFT`, `PAY`).
    to_publisher: mpsc::UnboundedSender<(u8, Vec<u8>)>,
    /// The publisher's latest `HEADER`.
    header: Option<Arc<[u8]>>,
}

impl Room {
    fn new(publisher: PeerId, to_publisher: mpsc::UnboundedSender<(u8, Vec<u8>)>) -> Room {
        Room { publisher, generation: 0, phase: Phase::Live, last_frame: rt::Instant::now(), subscribers: Vec::new(), to_publisher, header: None }
    }
}

pub(crate) struct Hub {
    limits: ReplicateLimits,
    rooms: HashMap<Id, Room>,
    /// Bytes in all queues; writers take theirs out without the hub's lock.
    queued: Arc<AtomicUsize>,
    /// Token bucket for `limits.rate`: bytes, and when it was last topped up.
    bucket: (f64, rt::Instant),
}

impl Hub {
    fn end(&mut self, id: &Id) {
        self.close(id, |state| state.ended = true);
    }

    /// Ends `id` here only: subscribers' streams close without `END`.
    fn cut(&mut self, id: &Id) {
        self.close(id, |state| state.broken = true);
    }

    fn close(&mut self, id: &Id, mark: impl Fn(&mut QueueState)) {
        if let Some(room) = self.rooms.remove(id) {
            for queue in room.subscribers {
                mark(&mut lock_queue(&queue));
                queue.notify.notify_one();
            }
        }
    }

    /// The room for `id`'s stream from `publisher`, whose messages go to `out`; its generation.
    /// `Create` takes the publisher's own room over again (and sends `OK` and who's there), or
    /// makes one and sends `OK`; `Mirror` only makes one, and the caller says `OK` once upstream.
    fn open(&mut self, id: Id, publisher: PeerId, out: &mpsc::UnboundedSender<(u8, Vec<u8>)>, opening: Opening) -> std::result::Result<u64, &'static str> {
        let (max_streams, per_publisher) = (self.limits.max_streams, self.limits.max_streams_per_publisher);
        let theirs = self.rooms.values().filter(|room| room.publisher == publisher).count();
        let count = self.rooms.len();
        match self.rooms.get_mut(&id) {
            Some(room) if room.publisher != publisher || opening == Opening::Mirror => Err("taken"),
            Some(room) => {
                room.generation += 1;
                room.phase = Phase::Live;
                room.last_frame = rt::Instant::now();
                room.to_publisher = out.clone();
                // Taking the stream over again: who's still there.
                let _ = out.send((OK, Vec::new()));
                for queue in &room.subscribers {
                    let _ = out.send((JOINED, queue.peer.to_bytes()));
                }
                Ok(room.generation)
            }
            None if count >= max_streams || theirs >= per_publisher => Err("full"),
            None => {
                self.rooms.insert(id, Room::new(publisher, out.clone()));
                if opening == Opening::Create {
                    let _ = out.send((OK, Vec::new()));
                }
                Ok(0)
            }
        }
    }

    fn is_current(&self, id: &Id, generation: u64) -> bool {
        self.rooms.get(id).is_some_and(|room| room.generation == generation)
    }

    /// A publisher's frame (`DATA` or `HEADER`) for generation `generation` of `id`, and whether it
    /// was paid for: the one place a room's phase moves while its publisher is there.
    fn frame(&mut self, id: &Id, generation: u64, kind: u8, frame: Vec<u8>, credit: Credit) -> Verdict {
        let unpaid_grace = self.limits.unpaid_grace;
        let Some(room) = self.rooms.get_mut(id).filter(|room| room.generation == generation) else { return Verdict::Stop };
        if credit == Credit::Out {
            let now = rt::Instant::now();
            match room.phase {
                Phase::Unpaid { since } if now.duration_since(since) > unpaid_grace => {
                    let _ = room.to_publisher.send((ERROR, b"unpaid".to_vec()));
                    self.cut(id);
                    return Verdict::Cut;
                }
                Phase::Unpaid { .. } => {}
                Phase::Live | Phase::Away { .. } => room.phase = Phase::Unpaid { since: now },
            }
            return Verdict::Dropped;
        }
        room.phase = Phase::Live;
        match kind {
            HEADER => self.set_header(id, frame.into()),
            _ => self.push(id, DATA, frame.into()),
        }
        Verdict::Forwarded
    }

    /// Generation `generation`'s publisher stream ended: closed (`broken: false`, the room ends),
    /// or broke (it waits out `grace` for the publisher to come back).
    fn publisher_left(&mut self, id: &Id, generation: u64, broken: bool) {
        if !self.is_current(id, generation) {
            return;
        }
        if broken {
            self.rooms.get_mut(id).expect("current").phase = Phase::Away { since: rt::Instant::now() };
        } else {
            self.end(id);
        }
    }

    /// Rooms whose publisher didn't come back in time, or that went quiet.
    fn expired(&self) -> Vec<Id> {
        let (grace, idle) = (self.limits.grace, self.limits.idle);
        let expired = |room: &Room| match room.phase {
            Phase::Away { since } if since.elapsed() > grace => true,
            _ => room.last_frame.elapsed() > idle,
        };
        self.rooms.iter().filter(|(_, room)| expired(room)).map(|(id, _)| *id).collect()
    }

    /// Keeps `header` for new subscribers of `id`, and queues it for the current ones that speak `/2`.
    fn set_header(&mut self, id: &Id, header: Arc<[u8]>) {
        if let Some(room) = self.rooms.get_mut(id) {
            room.header = Some(header.clone());
            self.push(id, HEADER, header);
        }
    }

    /// Queues `frame` (`DATA` or `HEADER`) for every subscriber of `id`, dropping old frames where
    /// queues are full.
    fn push(&mut self, id: &Id, kind: u8, frame: Arc<[u8]>) {
        let Some(room) = self.rooms.get_mut(id) else { return };
        room.last_frame = rt::Instant::now();
        let limits = &self.limits;
        for queue in room.subscribers.iter().filter(|q| kind == DATA || q.v2) {
            if let Some(rate) = limits.rate {
                let (tokens, at) = &mut self.bucket;
                let now = rt::Instant::now();
                *tokens = (*tokens + now.duration_since(*at).as_secs_f64() * rate as f64).min(rate as f64);
                *at = now;
                if *tokens < frame.len() as f64 {
                    continue; // over the relay's rate: this subscriber misses the frame
                }
                *tokens -= frame.len() as f64;
            }
            let mut state = lock_queue(queue);
            state.frames.push_back((kind, frame.clone()));
            state.bytes += frame.len();
            let mut queued = self.queued.fetch_add(frame.len(), Ordering::Relaxed) + frame.len();
            // ponytail: over the relay-wide cap, the queue being pushed to drops, not the longest one.
            while state.frames.len() > 1
                && (state.frames.len() > limits.queue_frames || state.bytes > limits.queue_bytes || queued > limits.max_queued)
            {
                let (_, old) = state.frames.pop_front().expect("more than one");
                state.bytes -= old.len();
                queued = self.queued.fetch_sub(old.len(), Ordering::Relaxed) - old.len();
            }
            drop(state);
            queue.notify.notify_one();
        }
    }
}

fn lock_queue(queue: &Queue) -> std::sync::MutexGuard<'_, QueueState> {
    queue.state.lock().expect("replicate queue lock poisoned")
}

fn lock_hub(hub: &Mutex<Hub>) -> std::sync::MutexGuard<'_, Hub> {
    hub.lock().expect("replicate hub lock poisoned")
}

/// What the relay's handlers share: the rooms, and the ledger to charge.
#[derive(Clone)]
struct Relay {
    /// To subscribe upstream for `MIRROR`.
    node: WeakNode,
    hub: Arc<Mutex<Hub>>,
    ledger: Shared<Ledger>,
    terms: Terms,
    relaying: Arc<AtomicBool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Credit {
    Ok,
    /// Charged, but less than a quarter of the free allowance is left: time to pay.
    Low,
    /// Not charged: the bytes are dropped.
    Out,
}

impl Relay {
    /// Charges `peer` for `bytes`, unless it's out of credit.
    fn charge(&self, peer: PeerId, bytes: usize) -> Credit {
        let mut ledger = lock(&self.ledger);
        let left = ledger.balance(&peer) + i128::from(self.terms.free_allowance);
        if left <= 0 {
            return Credit::Out;
        }
        ledger.record_replicated(peer, bytes as u64);
        if left - (bytes as i128) < i128::from(self.terms.free_allowance / 4) {
            Credit::Low
        } else {
            Credit::Ok
        }
    }
}

impl Relay {
    /// `PAY`'s payload if it's time to ask `peer` to pay: when credit runs low, so it pays before
    /// frames drop, and again every [`PAY_AGAIN`] while it stays short (a payment may not have
    /// covered it, or failed). The payload is what it owes beyond what it gave, `u64` BE: paying
    /// that refills its allowance.
    fn ask_to_pay(&self, peer: PeerId, credit: Credit, asked: &mut Option<rt::Instant>) -> Option<Vec<u8>> {
        if credit == Credit::Ok {
            *asked = None;
            return None;
        }
        if asked.is_some_and(|at| at.elapsed() < PAY_AGAIN) {
            return None;
        }
        *asked = Some(rt::Instant::now());
        let owed = u64::try_from(-lock(&self.ledger).balance(&peer)).unwrap_or(0);
        Some(owed.to_be_bytes().to_vec())
    }
}

/// Serves `/libp2p-rtc/replicate/1` and `/2` as a relay: while we relay, with `limits`, charging `ledger`.
/// `fill` gets how full the streams are, in percent of the limits, for the load we announce.
pub(crate) fn serve(node: &Node, limits: ReplicateLimits, terms: Terms, fill: Arc<std::sync::atomic::AtomicU8>) -> Result<()> {
    let mut incoming = node.accept_raw(PROTOCOL)?;
    let mut incoming_2 = node.accept_raw(PROTOCOL_2)?;
    let hub = Arc::new(Mutex::new(Hub { limits, rooms: HashMap::new(), queued: Arc::default(), bucket: (0.0, rt::Instant::now()) }));
    *lock(&node.replicate_hub) = Some(Arc::downgrade(&hub));
    let relay = Relay { node: node.downgrade(), hub: hub.clone(), ledger: node.ledger.clone(), terms, relaying: node.relaying.clone() };
    rt::spawn(reap(Arc::downgrade(&hub), fill));
    let relay_2 = relay.clone();
    rt::spawn(async move {
        // Ends once the node is gone (with it, the sender of `incoming`), and the reaper with the hub.
        while let Some(stream) = incoming.next().await {
            rt::spawn(handle(relay.clone(), stream, false));
        }
    });
    rt::spawn(async move {
        while let Some(stream) = incoming_2.next().await {
            rt::spawn(handle(relay_2.clone(), stream, true));
        }
    });
    Ok(())
}

pub(crate) type HubRef = Weak<Mutex<Hub>>;

/// What this relay's replicator queues hold, for [`Node::flow`].
#[derive(Debug, Clone, serde::Serialize)]
pub struct ReplicateFlow {
    /// Bytes in all subscribers' queues: at most `max_queued`.
    pub queued_bytes: usize,
    pub max_queued: usize,
    /// One subscriber's queue holds at most this many frames and bytes.
    pub queue_frames: usize,
    pub queue_bytes: usize,
    pub streams: Vec<StreamFlow>,
}

/// One stream on this relay. Its id isn't shown: with the ticket's key, it's what subscribes.
#[derive(Debug, Clone, serde::Serialize)]
pub struct StreamFlow {
    pub publisher: PeerId,
    /// `live`, `unpaid` (its frames dropped for want of credit) or `away` (in its grace period).
    pub phase: &'static str,
    pub subscribers: Vec<SubscriberFlow>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct SubscriberFlow {
    pub peer: PeerId,
    /// Frames and bytes waiting to be written to it.
    pub frames: usize,
    pub bytes: usize,
}

/// The replicator queues, while we serve replicator streams.
pub(crate) fn flow(node: &Node) -> Option<ReplicateFlow> {
    let hub = lock(&node.replicate_hub).as_ref()?.upgrade()?;
    let hub = lock_hub(&hub);
    let streams = hub
        .rooms
        .values()
        .map(|room| StreamFlow {
            publisher: room.publisher,
            phase: match room.phase {
                Phase::Live => "live",
                Phase::Unpaid { .. } => "unpaid",
                Phase::Away { .. } => "away",
            },
            subscribers: room
                .subscribers
                .iter()
                .map(|q| {
                    let state = lock_queue(q);
                    SubscriberFlow { peer: q.peer, frames: state.frames.len(), bytes: state.bytes }
                })
                .collect(),
        })
        .collect();
    Some(ReplicateFlow {
        queued_bytes: hub.queued.load(Ordering::Relaxed),
        max_queued: hub.limits.max_queued,
        queue_frames: hub.limits.queue_frames,
        queue_bytes: hub.limits.queue_bytes,
        streams,
    })
}

/// Ends streams whose publisher didn't come back in time, or that went quiet.
async fn reap(hub: Weak<Mutex<Hub>>, fill: Arc<std::sync::atomic::AtomicU8>) {
    loop {
        rt::sleep(Duration::from_secs(1)).await;
        let Some(hub) = hub.upgrade() else { return };
        let mut hub = lock_hub(&hub);
        let share = |n: usize, max: usize| if max == 0 { 1.0 } else { n as f64 / max as f64 };
        let queued = hub.queued.load(std::sync::atomic::Ordering::Relaxed);
        let full = share(hub.rooms.len(), hub.limits.max_streams).max(share(queued, hub.limits.max_queued));
        fill.store((full.min(1.0) * 100.0) as u8, std::sync::atomic::Ordering::Relaxed);
        for id in hub.expired() {
            hub.end(&id);
        }
    }
}

/// Records where a stream went, among `candidates` (plans/relay-selection.md, §6).
fn record_choice(node: &Node, candidates: &[(PeerId, Vec<Multiaddr>)], picks: Vec<(PeerId, bool)>) {
    use crate::autorelay::{Decision, Pick};
    let picks: Vec<Pick> = {
        let meter = lock(&node.meter);
        picks.into_iter().map(|(relay, ok)| Pick::new(relay, Some(ok), meter.through(&relay))).collect()
    };
    let mut book = lock(&node.relay_book);
    let decision = Decision {
        at: rt::SystemTime::now().duration_since(rt::UNIX_EPOCH).map_or(0, |d| d.as_secs()),
        kind: "stream",
        candidates: candidates.iter().take(8).map(|(r, _)| book.ranked(*r, None, None)).collect(),
        picks,
    };
    book.decided(decision);
}

/// Listens to our own stream through each of `relays` for [`CANARY_FOR`] (plans/relay-selection.md,
/// §4): we're both ends, so a relay that drops frames another delivers is to blame. Counts against
/// each relay that lost frames while another lost none and got some, and for each that lost none.
/// Frames every relay lost are our side's (or the stream's): no verdict.
async fn canary(node: Node, ticket: Ticket, relays: Vec<(PeerId, Vec<Multiaddr>)>) {
    let listen = |relay: PeerId, addrs: Vec<Multiaddr>| {
        let (node, ticket) = (node.clone(), Ticket { relays: addrs, ..ticket.clone() });
        async move {
            let Ok(mut sub) = node.subscribe(&ticket).await else { return (relay, None) };
            let (mut got, mut lost) = (0u64, 0u64);
            let _ = rt::timeout(CANARY_FOR, async {
                while let Some(Ok(frame)) = sub.next().await {
                    match frame {
                        Frame::Data(_) => got += 1,
                        Frame::Gap(n) => lost += n,
                        Frame::Header(_) => {}
                    }
                }
            })
            .await;
            (relay, Some((got, lost)))
        }
    };
    let heard = futures::future::join_all(relays.into_iter().map(|(r, a)| listen(r, a))).await;
    let mut book = lock(&node.relay_book);
    for (relay, delivered) in judge(&heard) {
        if !delivered {
            tracing::info!(%relay, "relay dropped frames of our stream that another delivered");
        }
        book.record(&relay, if delivered { Ok(()) } else { Err(crate::autorelay::Bad::Failed) });
    }
}

/// What canaries tell of each relay, from the frames each got and lost (`None`: couldn't
/// subscribe): `true` for a clean one, `false` for one that lost frames while another was clean.
/// Without a clean one there's nothing to compare with: no verdicts.
fn judge(heard: &[(PeerId, Option<(u64, u64)>)]) -> Vec<(PeerId, bool)> {
    let clean = |o: &Option<(u64, u64)>| matches!(o, Some((got, 0)) if *got > 0);
    if !heard.iter().any(|(_, o)| clean(o)) {
        return Vec::new();
    }
    heard
        .iter()
        .filter_map(|(relay, o)| match o {
            Some((_, lost)) if *lost > 0 => Some((*relay, false)),
            o if clean(o) => Some((*relay, true)),
            _ => None,
        })
        .collect()
}

/// A relay's subnets and its operator family, from the relay book or its announcement.
fn relay_groups(
    book: &HashMap<PeerId, crate::autorelay::KnownRelay>,
    announced: &[crate::AnnouncedRelay],
    relay: &PeerId,
    addrs: &[Multiaddr],
) -> BTreeSet<String> {
    let mut groups = crate::discovery::groups(addrs);
    let family = book.get(relay).and_then(|k| k.family).or_else(|| announced.iter().find(|a| a.relay == *relay)?.family);
    groups.extend(family.map(crate::discovery::family_group));
    groups
}

/// `v2`: the peer speaks `/2`.
async fn handle(relay: Relay, stream: RawStream, v2: bool) {
    let peer = stream.peer();
    let (mut r, mut w) = stream.split();
    let Ok(Ok(Some((kind, payload)))) = rt::timeout(HANDSHAKE_TIMEOUT, read_msg(&mut r)).await else { return };
    let (id, rest) = match (kind, payload.len()) {
        (MIRROR, 16..) if v2 => payload.split_at(16),
        (CREATE | SUBSCRIBE, 16) => (payload.as_slice(), &[][..]),
        _ => return,
    };
    let id = Id::try_from(id).expect("16 bytes");
    if !relay.relaying.load(Ordering::Relaxed) {
        let _ = write_msg(&mut w, ERROR, b"off").await;
        return;
    }
    let result = match kind {
        CREATE => publish(&relay, peer, id, r, w).await,
        SUBSCRIBE => subscribe(&relay, peer, id, v2, r, w).await,
        _ => match decode_addrs(rest) {
            Some(upstream) => mirror(&relay, peer, id, upstream, r, w).await,
            None => write_msg(&mut w, ERROR, b"bad addresses").await,
        },
    };
    if let Err(e) = result {
        tracing::debug!(%peer, error = %e, "replicate stream ended");
    }
}

/// `MIRROR`'s addresses: `(u16 len ‖ multiaddr bytes)…`.
fn encode_addrs(addrs: &[Multiaddr]) -> Vec<u8> {
    let mut out = Vec::new();
    for addr in addrs {
        out.extend_from_slice(&(addr.as_ref().len() as u16).to_be_bytes());
        out.extend_from_slice(addr.as_ref());
    }
    out
}

fn decode_addrs(mut bytes: &[u8]) -> Option<Vec<Multiaddr>> {
    let mut addrs = Vec::new();
    while !bytes.is_empty() {
        let len = usize::from(u16::from_be_bytes(bytes.get(..2)?.try_into().ok()?));
        addrs.push(Multiaddr::try_from(bytes.get(2..2 + len)?.to_vec()).ok()?);
        bytes = &bytes[2 + len..];
    }
    (!addrs.is_empty()).then_some(addrs)
}

/// Copies stream `id` from the relay at `upstream` into a room of ours, for `publisher`, who pays
/// for it like an upload and hears who subscribes here. We pay the upstream relay as its
/// subscriber. Ends when the upstream stream ends or breaks, or the publisher closes its stream.
async fn mirror(relay: &Relay, publisher: PeerId, id: Id, upstream: Vec<Multiaddr>, mut r: ReadHalf<RawStream>, mut w: WriteHalf<RawStream>) -> std::io::Result<()> {
    let Some(node) = relay.node.upgrade() else { return Ok(()) };
    let Some((source, addrs)) = relays_of(&upstream).into_iter().next().filter(|(source, _)| *source != node.peer_id()) else {
        return write_msg(&mut w, ERROR, b"bad addresses").await;
    };
    let (out, out_rx) = mpsc::unbounded_channel::<(u8, Vec<u8>)>();
    let opened = lock_hub(&relay.hub).open(id, publisher, &out, Opening::Mirror);
    let generation = match opened {
        Ok(generation) => generation,
        Err(why) => return write_msg(&mut w, ERROR, why.as_bytes()).await,
    };
    let (mut ur, mut uw) = match rt::timeout(HANDSHAKE_TIMEOUT * 2, node.open_on(source, &addrs, SUBSCRIBE, &id)).await {
        Ok(Ok((ur, uw, _))) => (ur, uw),
        outcome => {
            let error = outcome.map_or_else(|_| "timed out".to_owned(), |o| o.err().map(|e| e.to_string()).unwrap_or_default());
            tracing::debug!(%source, %error, "couldn't mirror a stream from its relay");
            lock_hub(&relay.hub).publisher_left(&id, generation, false);
            return write_msg(&mut w, ERROR, b"upstream").await;
        }
    };
    let _ = out.send((OK, Vec::new()));
    let (writer, writer_done) = spawn_writer(w, out_rx);
    // The publisher sends nothing more: its stream ending ends the mirror.
    let (closed_tx, mut closed) = tokio::sync::oneshot::channel::<()>();
    let watcher = rt::spawn(async move {
        while let Ok(Some(_)) = read_msg(&mut r).await {}
        let _ = closed_tx.send(());
    });
    let mut asked = None;
    let mut cut = false;
    loop {
        let msg = tokio::select! {
            msg = read_msg(&mut ur) => msg,
            _ = &mut closed => break,
        };
        let (kind, frame) = match msg {
            Ok(Some(msg)) => msg,
            _ => break, // upstream ended or broke
        };
        match kind {
            DATA | HEADER => {
                let credit = relay.charge(publisher, frame.len() + 5);
                if let Some(owed) = relay.ask_to_pay(publisher, credit, &mut asked) {
                    let _ = out.send((PAY, owed));
                }
                match lock_hub(&relay.hub).frame(&id, generation, kind, frame, credit) {
                    Verdict::Forwarded | Verdict::Dropped => {}
                    Verdict::Cut => {
                        cut = true;
                        break;
                    }
                    Verdict::Stop => break, // the publisher took the stream over here, or it ended
                }
            }
            PAY => pay(&relay.node, source, &frame),
            END => break,
            _ => {}
        }
    }
    lock_hub(&relay.hub).publisher_left(&id, generation, false);
    watcher.abort();
    if cut {
        let _ = rt::timeout(HANDSHAKE_TIMEOUT, writer_done).await;
    }
    writer.abort();
    uw.close().await
}

/// Writes a publisher's messages (`OK`, `JOINED`, `LEFT`, `PAY`, `ERROR`) in order, from every
/// handler of its room. `ERROR` is the last: the stream closes after it, and `done` fires.
fn spawn_writer(mut w: WriteHalf<RawStream>, mut out_rx: mpsc::UnboundedReceiver<(u8, Vec<u8>)>) -> (rt::JoinHandle, tokio::sync::oneshot::Receiver<()>) {
    let (done_tx, done) = tokio::sync::oneshot::channel::<()>();
    let writer = rt::spawn(async move {
        while let Some((kind, payload)) = out_rx.recv().await {
            if write_msg(&mut w, kind, &payload).await.is_err() {
                break;
            }
            if kind == ERROR {
                let _ = w.close().await;
                break;
            }
        }
        let _ = done_tx.send(());
    });
    (writer, done)
}

async fn publish(relay: &Relay, peer: PeerId, id: Id, r: ReadHalf<RawStream>, mut w: WriteHalf<RawStream>) -> std::io::Result<()> {
    let (out, out_rx) = mpsc::unbounded_channel::<(u8, Vec<u8>)>();
    let opened = lock_hub(&relay.hub).open(id, peer, &out, Opening::Create);
    let generation = match opened {
        Ok(generation) => generation,
        Err(why) => return write_msg(&mut w, ERROR, why.as_bytes()).await,
    };
    // Subscribers' handlers write to the publisher too, so its messages go through one writer.
    let (writer, writer_done) = spawn_writer(w, out_rx);
    let result = take_frames(relay, peer, id, generation, &out, r).await;
    if matches!(result, Ok(Verdict::Cut)) {
        let _ = rt::timeout(HANDSHAKE_TIMEOUT, writer_done).await;
    }
    writer.abort();
    result.map(|_| ())
}

/// Queues the publisher's frames for the subscribers until it closes, its stream breaks, a newer
/// stream of its own takes over, or it's cut for not paying (`Verdict::Cut`).
async fn take_frames(
    relay: &Relay,
    peer: PeerId,
    id: Id,
    generation: u64,
    out: &mpsc::UnboundedSender<(u8, Vec<u8>)>,
    mut r: ReadHalf<RawStream>,
) -> std::io::Result<Verdict> {
    let mut asked = None;
    loop {
        match read_msg(&mut r).await {
            Ok(Some((kind @ (DATA | HEADER), frame))) => {
                let credit = relay.charge(peer, frame.len() + 5);
                if let Some(owed) = relay.ask_to_pay(peer, credit, &mut asked) {
                    let _ = out.send((PAY, owed));
                }
                match lock_hub(&relay.hub).frame(&id, generation, kind, frame, credit) {
                    Verdict::Forwarded | Verdict::Dropped => {}
                    done => return Ok(done),
                }
            }
            // Newer kinds we don't know: ignored, so publishers can add them.
            Ok(Some(_)) => {}
            // The publisher closed: the stream is over.
            Ok(None) => {
                lock_hub(&relay.hub).publisher_left(&id, generation, false);
                return Ok(Verdict::Stop);
            }
            // Broken: wait out the grace period for the publisher to come back.
            Err(e) => {
                lock_hub(&relay.hub).publisher_left(&id, generation, true);
                return Err(e);
            }
        }
    }
}

async fn subscribe(relay: &Relay, peer: PeerId, id: Id, v2: bool, mut r: ReadHalf<RawStream>, mut w: WriteHalf<RawStream>) -> std::io::Result<()> {
    let queue = Arc::new(Queue { peer, v2, state: Mutex::default(), notify: Notify::new() });
    let queued = {
        let mut hub = lock_hub(&relay.hub);
        let max = hub.limits.max_subscribers;
        let queued = hub.queued.clone();
        match hub.rooms.get_mut(&id) {
            None => Err("unknown"),
            Some(room) if room.subscribers.len() >= max => Err("full"),
            Some(room) => {
                room.subscribers.push(queue.clone());
                let _ = room.to_publisher.send((JOINED, peer.to_bytes()));
                Ok((queued, room.header.clone().filter(|_| v2)))
            }
        }
    };
    let (queued, header) = match queued {
        Ok(queued) => queued,
        Err(why) => return write_msg(&mut w, ERROR, why.as_bytes()).await,
    };
    let result = forward(relay, peer, &queue, &queued, header, &mut r, &mut w).await;
    let mut hub = lock_hub(&relay.hub);
    if let Some(room) = hub.rooms.get_mut(&id) {
        room.subscribers.retain(|q| !Arc::ptr_eq(q, &queue));
        let _ = room.to_publisher.send((LEFT, peer.to_bytes()));
    }
    let left = std::mem::take(&mut lock_queue(&queue).bytes);
    queued.fetch_sub(left, Ordering::Relaxed);
    result
}

async fn forward(
    relay: &Relay,
    peer: PeerId,
    queue: &Queue,
    queued: &AtomicUsize,
    header: Option<Arc<[u8]>>,
    r: &mut ReadHalf<RawStream>,
    w: &mut WriteHalf<RawStream>,
) -> std::io::Result<()> {
    write_msg(w, OK, &[]).await?;
    let mut asked = None;
    // The header not sent yet, for want of credit: nothing goes before it.
    let mut owed = header;
    loop {
        let (frames, ended, broken) = {
            let mut state = lock_queue(queue);
            let frames = std::mem::take(&mut state.frames);
            queued.fetch_sub(std::mem::take(&mut state.bytes), Ordering::Relaxed);
            (frames, state.ended, state.broken)
        };
        if broken {
            return w.close().await;
        }
        // The whole backlog in one write: flushing each frame can't keep up with a burst.
        let mut batch = Vec::new();
        let mut send = |kind: u8, frame: &[u8]| {
            let credit = relay.charge(peer, frame.len() + 5);
            if let Some(due) = relay.ask_to_pay(peer, credit, &mut asked) {
                push_msg(&mut batch, PAY, &due);
            }
            if credit != Credit::Out {
                push_msg(&mut batch, kind, frame);
            }
            credit != Credit::Out
        };
        for (kind, frame) in owed.take().map(|header| (HEADER, header)).into_iter().chain(frames) {
            if kind == DATA
                && let Some(header) = owed.take()
                && !send(HEADER, &header)
            {
                owed = Some(header);
                continue;
            }
            if !send(kind, &frame) && kind == HEADER {
                owed = Some(frame);
            }
        }
        if !batch.is_empty() {
            w.write_all(&batch).await?;
            w.flush().await?;
        }
        if ended {
            write_msg(w, END, &[]).await?;
            return w.close().await;
        }
        // A subscriber only listens: anything it sends, or its closing, ends the subscription.
        let mut byte = [0u8; 1];
        tokio::select! {
            _ = queue.notify.notified() => {}
            _ = r.read(&mut byte) => return Ok(()),
        }
    }
}

// --- Publisher ---

/// How to [`Node::publish`].
#[derive(Debug, Clone)]
pub struct PublishOptions {
    /// How many relays carry the stream; subscribers switch between them if one fails.
    pub relays: usize,
    /// Relays to use, in order, each with addresses ending in `/p2p/<relay id>`. Empty: our
    /// reserved relays first, then announced and known ones.
    pub candidates: Vec<Multiaddr>,
    /// How many more relays (at most [`MAX_MIRRORS`]) copy the stream from the ones we upload
    /// to, for more subscribers than those take. They're in the ticket too; we upload once per
    /// relay in `relays` either way.
    pub mirrors: usize,
    /// How often, with 2 or more relays, to listen to our own stream through each of them for
    /// [`CANARY_FOR`], and count the frames one relay drops while another delivers them against
    /// it (plans/relay-selection.md, §4); `None` never does.
    pub canary_every: Option<Duration>,
}

impl Default for PublishOptions {
    fn default() -> Self {
        Self { relays: 1, candidates: Vec::new(), mirrors: 0, canary_every: Some(CANARY_EVERY) }
    }
}

/// What a [`Publication`] hands its task: sealed frames and headers.
enum Outgoing {
    Data(Vec<u8>),
    Header(Vec<u8>),
}

/// A stream we publish. Dropping it (or [`Publication::close`]) ends it for subscribers.
pub struct Publication {
    tx: mpsc::Sender<Outgoing>,
    ticket: watch::Receiver<Ticket>,
    subscribers: watch::Receiver<HashSet<PeerId>>,
    cipher: ChaCha20Poly1305,
    epoch: u32,
    seq: u64,
    headers: u64,
}

impl Publication {
    /// The current ticket. It changes when the stream moves to other relays: see [`Publication::tickets`].
    pub fn ticket(&self) -> Ticket {
        self.ticket.borrow().clone()
    }

    /// Changes whenever the stream's relays change; share each new ticket.
    pub fn tickets(&self) -> watch::Receiver<Ticket> {
        self.ticket.clone()
    }

    /// Who subscribes, on any of our relays; changes as peers subscribe and leave. Relays that
    /// predate `JOINED` don't say, so their subscribers aren't in it.
    pub fn subscribers(&self) -> watch::Receiver<HashSet<PeerId>> {
        self.subscribers.clone()
    }

    /// Sends one frame of at most [`MAX_PAYLOAD`] bytes to every subscriber. Waits while the
    /// relays are slower than we send.
    pub async fn send(&mut self, frame: &[u8]) -> Result<()> {
        if frame.len() > MAX_PAYLOAD {
            return Err(Error::Replicate(format!("frame of {} bytes; at most {MAX_PAYLOAD}", frame.len())));
        }
        let sealed = seal(&self.cipher, self.epoch, self.seq, frame);
        self.seq += 1;
        self.tx.send(Outgoing::Data(sealed)).await.map_err(|_| Error::Replicate("the stream has ended".into()))
    }

    /// Sets the header, at most [`MAX_PAYLOAD`] bytes: relays keep the latest and send it to each
    /// new subscriber before any frame (codec setup, the latest keyframe), and to the current
    /// ones as it changes. Relays that only speak `/replicate/1` don't keep it.
    pub async fn set_header(&mut self, header: &[u8]) -> Result<()> {
        if header.len() > MAX_PAYLOAD {
            return Err(Error::Replicate(format!("header of {} bytes; at most {MAX_PAYLOAD}", header.len())));
        }
        let sealed = seal(&self.cipher, self.epoch, HEADER_SEQ | self.headers, header);
        self.headers += 1;
        self.tx.send(Outgoing::Header(sealed)).await.map_err(|_| Error::Replicate("the stream has ended".into()))
    }

    /// Ends the stream, like dropping it: subscribers get the end after the frames already sent.
    pub fn close(self) {}
}

/// What a link's reader reports to its [`PublishTask`].
enum LinkEvent {
    Broken(PeerId),
    /// The relay closed our stream with `ERROR` (`unpaid`: we were out of credit).
    Cut { relay: PeerId, why: String },
    Joined { relay: PeerId, peer: PeerId },
    Left { relay: PeerId, peer: PeerId },
}

/// One relay carrying our stream.
struct Link {
    relay: PeerId,
    addrs: Vec<Multiaddr>,
    w: WriteHalf<RawStream>,
    reader: rt::JoinHandle,
    /// It speaks `/replicate/2`.
    v2: bool,
    /// It copies the stream from another of our relays (`MIRROR`): we send it nothing.
    mirror: bool,
}

impl Node {
    /// Publishes a live stream through relays (see `plans/replicator.md`). Fails if no relay
    /// takes it.
    pub async fn publish(&self, options: PublishOptions) -> Result<Publication> {
        let (id, key, epoch) = (random::<16>(), random::<32>(), u32::from_be_bytes(random()));
        let (events_tx, events_rx) = mpsc::unbounded_channel();
        let mut links: Vec<Link> = Vec::new();
        let candidates = self.replicators(&options).await?;
        let mut picks = Vec::new();
        for (relay, addrs) in candidates.iter().cloned() {
            if links.len() >= options.relays.max(1) {
                break;
            }
            let attached = self.attach(id, relay, addrs, None, &events_tx).await;
            picks.push((relay, attached.is_ok()));
            match attached {
                Ok(link) => links.push(link),
                Err(e) => tracing::debug!(%relay, error = %e, "relay didn't take the stream"),
            }
        }
        record_choice(self, &candidates, picks);
        if links.is_empty() {
            return Err(Error::Replicate("no relay took the stream".into()));
        }
        add_mirrors(self, id, &mut links, candidates, options.mirrors, &events_tx).await;
        let ticket = Ticket { publisher: self.peer_id, id, key, relays: links.iter().flat_map(|l| l.addrs.clone()).collect() };
        let (ticket_tx, ticket_rx) = watch::channel(ticket);
        let (tx, rx) = mpsc::channel(crate::WINDOW);
        let (subscribers_tx, subscribers_rx) = watch::channel(HashSet::new());
        let options_canary = options.canary_every.map(|every| rt::Instant::now() + every);
        let task = PublishTask {
            node: self.downgrade(),
            id,
            options,
            links,
            events_tx,
            events_rx,
            ticket: ticket_tx,
            subscriptions: HashMap::new(),
            subscribers: subscribers_tx,
            header: None,
            next_canary: options_canary,
            cut: HashMap::new(),
        };
        rt::spawn(task.run(rx));
        Ok(Publication { tx, ticket: ticket_rx, subscribers: subscribers_rx, cipher: cipher(&key), epoch, seq: 0, headers: 0 })
    }

    /// Relays that may replicate, best first, with their addresses (each ending in `/p2p/<relay>`).
    async fn replicators(&self, options: &PublishOptions) -> Result<Vec<(PeerId, Vec<Multiaddr>)>> {
        if !options.candidates.is_empty() {
            return Ok(relays_of(&options.candidates));
        }
        let status = self.status().await?;
        let book = lock(&self.relay_book).relays.clone();
        let mut out: Vec<(PeerId, Vec<Multiaddr>)> = Vec::new();
        let mut add = |relay: PeerId, addrs: &[Multiaddr]| {
            let addrs: Vec<Multiaddr> = addrs.iter().filter(|a| !a.iter().any(|p| p == Protocol::P2pCircuit)).map(|a| with_p2p(a, relay)).collect();
            // Flagged or blocked relays aren't used unless the app names them (`via`).
            let avoided = book.get(&relay).is_some_and(crate::autorelay::KnownRelay::avoided);
            if !addrs.is_empty() && relay != self.peer_id && !avoided && !out.iter().any(|(r, _)| *r == relay) {
                out.push((relay, addrs));
            }
        };
        let replicates = |l: &Option<crate::RelayLimits>| l.as_ref().is_some_and(|l| l.replicate.is_some());
        let announced = |relay: PeerId| status.relays.iter().find(|a| a.relay == relay);
        // Relays we're reserved on: connected, and with credit. Those that announced they don't
        // replicate are skipped; others are tried, on the address we reach them at if nothing else.
        for relay in &status.reservations {
            match (announced(*relay), book.get(relay)) {
                (Some(a), _) if a.limits.replicate.is_none() => {}
                (Some(a), _) => add(*relay, &a.addrs),
                (None, Some(known)) if !known.addrs.is_empty() => add(*relay, &known.addrs),
                _ => {
                    let direct = status.connections.iter().filter(|c| c.peer == *relay && c.kind == crate::ConnectionKind::Direct);
                    add(*relay, &direct.map(|c| c.addr.clone()).collect::<Vec<_>>());
                }
            }
        }
        for a in status.relays.iter().filter(|a| a.limits.replicate.is_some()) {
            add(a.relay, &a.addrs);
        }
        for (relay, known) in book.iter().filter(|(_, k)| replicates(&k.limits)) {
            add(*relay, &known.addrs);
        }
        // Nearly full relays last; among the rest, relays sharing a subnet or family with one
        // before them go behind those that don't (plans/relay-selection.md, §1, §3).
        let load = |relay: &PeerId| match (book.get(relay), announced(*relay)) {
            (Some(known), _) => known.load_now(),
            (None, Some(a)) => a.load,
            (None, None) => crate::Load::None,
        };
        let (open, full): (Vec<_>, Vec<_>) = out.into_iter().partition(|(r, _)| load(r) != crate::Load::Severe);
        let mut out = crate::discovery::diversify(open, BTreeSet::new(), |(r, a)| relay_groups(&book, &status.relays, r, a));
        out.extend(full);
        Ok(out)
    }

    /// Opens our stream `id` on `relay`, or with `mirror` asks it to copy the stream from the relay
    /// at those addresses; its reader reports subscribers and a break on `events`.
    async fn attach(&self, id: Id, relay: PeerId, addrs: Vec<Multiaddr>, mirror: Option<&[Multiaddr]>, events: &mpsc::UnboundedSender<LinkEvent>) -> Result<Link> {
        let (kind, payload) = match mirror {
            Some(source) => (MIRROR, [&id[..], &encode_addrs(source)].concat()),
            None => (CREATE, id.to_vec()),
        };
        let (mut r, w, v2) = rt::timeout(HANDSHAKE_TIMEOUT * 2, self.open_on(relay, &addrs, kind, &payload))
            .await
            .map_err(|_| Error::Replicate(format!("{relay} didn't answer")))??;
        let (node, events) = (self.downgrade(), events.clone());
        let reader = rt::spawn(async move {
            while let Ok(Some((kind, payload))) = read_msg(&mut r).await {
                let peer = || PeerId::from_bytes(&payload).ok();
                match kind {
                    PAY => pay(&node, relay, &payload),
                    ERROR => {
                        let why = String::from_utf8_lossy(&payload).into_owned();
                        let _ = events.send(LinkEvent::Cut { relay, why });
                        return;
                    }
                    JOINED => {
                        if let Some(peer) = peer() {
                            let _ = events.send(LinkEvent::Joined { relay, peer });
                        }
                    }
                    LEFT => {
                        if let Some(peer) = peer() {
                            let _ = events.send(LinkEvent::Left { relay, peer });
                        }
                    }
                    _ => {}
                }
            }
            let _ = events.send(LinkEvent::Broken(relay));
        });
        Ok(Link { relay, addrs, w, reader, v2, mirror: mirror.is_some() })
    }

    /// Connects to `relay`, opens a replicate stream (`/2` if it speaks it) and sends `kind
    /// payload`; `ERROR` is an error. `true` with `/2`.
    async fn open_on(&self, relay: PeerId, addrs: &[Multiaddr], kind: u8, payload: &[u8]) -> Result<(ReadHalf<RawStream>, WriteHalf<RawStream>, bool)> {
        self.dial(relay, addrs.to_vec()).await?;
        let (stream, v2) = match self.open_raw(relay, PROTOCOL_2).await {
            Ok(stream) => (stream, true),
            Err(Error::UnsupportedProtocol(_)) => (self.open_raw(relay, PROTOCOL).await?, false),
            Err(e) => return Err(e),
        };
        let (mut r, mut w) = stream.split();
        if kind == MIRROR && !v2 {
            return Err(Error::Replicate(format!("{relay} doesn't speak {PROTOCOL_2}")));
        }
        write_msg(&mut w, kind, payload).await?;
        let answer = read_msg(&mut r).await?;
        // Scored: a relay taking the stream, or refusing one it has room for by its own word.
        match &answer {
            Some((OK, _)) => lock(&self.relay_book).record(&relay, Ok(())),
            Some((ERROR, why)) if kind != SUBSCRIBE && (why == b"full" || why == b"off") => {
                lock(&self.relay_book).record(&relay, Err(crate::autorelay::Bad::Refused));
            }
            _ => {}
        }
        match answer {
            Some((OK, _)) => Ok((r, w, v2)),
            Some((ERROR, why)) => Err(Error::Replicate(format!("{relay}: {}", String::from_utf8_lossy(&why)))),
            _ => Err(Error::Replicate(format!("{relay} closed the stream"))),
        }
    }
}

/// Adds mirrors until there are `wanted`: relays among `candidates` not in `links` yet, each
/// copying from one of the relays we upload to, in turn.
async fn add_mirrors(node: &Node, id: Id, links: &mut Vec<Link>, candidates: Vec<(PeerId, Vec<Multiaddr>)>, wanted: usize, events: &mpsc::UnboundedSender<LinkEvent>) {
    let wanted = wanted.min(MAX_MIRRORS);
    let sources: Vec<Vec<Multiaddr>> = links.iter().filter(|l| !l.mirror).map(|l| l.addrs.clone()).collect();
    if sources.is_empty() {
        return;
    }
    for (relay, addrs) in candidates {
        let have = links.iter().filter(|l| l.mirror).count();
        if have >= wanted {
            break;
        }
        if links.iter().any(|l| l.relay == relay) {
            continue;
        }
        let source = &sources[have % sources.len()];
        match node.attach(id, relay, addrs, Some(source), events).await {
            Ok(link) => {
                tracing::info!(%relay, "relay mirrors our stream");
                links.push(link);
            }
            Err(e) => tracing::debug!(%relay, error = %e, "relay didn't mirror the stream"),
        }
    }
}

/// A replicate stream with `relay` broke without `END`: if we're still connected to it, the relay
/// cut it, which counts against it (a broken connection doesn't).
async fn cut_off(node: &Node, relay: PeerId) {
    // The connection may be closing too: give it a moment to show.
    rt::sleep(Duration::from_millis(500)).await;
    if node.status().await.is_ok_and(|s| s.connections.iter().any(|c| c.peer == relay)) {
        lock(&node.relay_book).record(&relay, Err(crate::autorelay::Bad::Failed));
    }
}

/// Buys credit from `relay` after it said `PAY` (`payload`: what we owe, from relays that say), in
/// the background so frames keep being read. One payment per relay at a time, whichever of our
/// streams (publications, subscriptions, mirrors) it asked on; a relay asks again while we're
/// still short. The payment stops if the node goes away.
fn pay(node: &WeakNode, relay: PeerId, payload: &[u8]) {
    if !lock(&node.payments).insert(relay) {
        return;
    }
    let owed = <[u8; 8]>::try_from(payload).map_or(0, u64::from_be_bytes);
    // Browsers hash on the page (in slices, or a worker): a big debt is paid over several asks.
    let bytes = if cfg!(target_arch = "wasm32") { PAY_BYTES } else { owed.max(PAY_BYTES) };
    let node = node.clone();
    rt::spawn(async move {
        match crate::buy_credit(&node, relay, bytes).await {
            Ok(bytes) => tracing::debug!(%relay, bytes, "paid for replication"),
            Err(Error::Shutdown) => {}
            Err(e) => tracing::warn!(%relay, error = %e, "paying for replication failed"),
        }
        lock(&node.payments).remove(&relay);
    });
}

struct PublishTask {
    node: WeakNode,
    id: Id,
    options: PublishOptions,
    links: Vec<Link>,
    events_tx: mpsc::UnboundedSender<LinkEvent>,
    events_rx: mpsc::UnboundedReceiver<LinkEvent>,
    ticket: watch::Sender<Ticket>,
    /// Subscriptions by relay and subscriber: a peer may subscribe more than once, briefly, as
    /// it moves between relays or reconnects.
    subscriptions: HashMap<(PeerId, PeerId), usize>,
    subscribers: watch::Sender<HashSet<PeerId>>,
    /// The latest header, sealed: every relay that speaks `/2` gets it, new ones too.
    header: Option<Vec<u8>>,
    /// When to listen to our own stream through our relays next (see [`canary`]).
    next_canary: Option<rt::Instant>,
    /// Relays that cut our stream, and when: not tried again for [`CUT_AVOID`]. A payment we
    /// owe them may still be solving; by then it's done.
    cut: HashMap<PeerId, rt::Instant>,
}

impl PublishTask {
    async fn run(mut self, mut rx: mpsc::Receiver<Outgoing>) {
        let mut last_attempt: Option<rt::Instant> = None;
        loop {
            tokio::select! {
                out = rx.recv() => {
                    let (kind, frame) = match out {
                        Some(Outgoing::Data(frame)) => (DATA, frame),
                        Some(Outgoing::Header(header)) => (HEADER, self.header.insert(header).clone()),
                        None => break,
                    };
                    let mut broken = Vec::new();
                    for link in self.links.iter_mut().filter(|l| !l.mirror && (kind == DATA || l.v2)) {
                        if write_msg(&mut link.w, kind, &frame).await.is_err() {
                            broken.push(link.relay);
                        }
                    }
                    for relay in broken {
                        self.drop_link(relay);
                    }
                }
                Some(event) = self.events_rx.recv() => match event {
                    // Its own word, for our debt: not held against it.
                    LinkEvent::Cut { relay, why } => {
                        tracing::info!(%relay, %why, "relay cut our stream");
                        self.cut.insert(relay, rt::Instant::now());
                        self.drop_link(relay);
                    }
                    LinkEvent::Broken(relay) => {
                        if let Some(node) = self.node.upgrade() {
                            cut_off(&node, relay).await;
                        }
                        self.drop_link(relay);
                    }
                    // Our mirrors subscribe to our relays, and our canaries are us: not listeners.
                    LinkEvent::Joined { peer, .. } | LinkEvent::Left { peer, .. }
                        if self.links.iter().any(|l| l.relay == peer) || peer == self.ticket.borrow().publisher => {}
                    LinkEvent::Joined { relay, peer } => {
                        *self.subscriptions.entry((relay, peer)).or_default() += 1;
                        self.update_subscribers();
                    }
                    LinkEvent::Left { relay, peer } => {
                        if let Some(n) = self.subscriptions.get_mut(&(relay, peer)) {
                            *n -= 1;
                            if *n == 0 {
                                self.subscriptions.remove(&(relay, peer));
                            }
                        }
                        self.update_subscribers();
                    }
                },
            }
            if let (Some(due), Some(every)) = (self.next_canary, self.options.canary_every)
                && due <= rt::Instant::now()
            {
                self.next_canary = Some(rt::Instant::now() + every);
                let relays: Vec<(PeerId, Vec<Multiaddr>)> = self.links.iter().map(|l| (l.relay, l.addrs.clone())).collect();
                if let (true, Some(node)) = (relays.len() >= 2, self.node.upgrade()) {
                    rt::spawn(canary(node, self.ticket.borrow().clone(), relays));
                }
            }
            let (uploads, mirrors) = self.links.iter().fold((0, 0), |(u, m), l| if l.mirror { (u, m + 1) } else { (u + 1, m) });
            let short = uploads < self.options.relays.max(1) || mirrors < self.options.mirrors.min(MAX_MIRRORS);
            if short && last_attempt.is_none_or(|at| at.elapsed() > RETRY * 5) {
                last_attempt = Some(rt::Instant::now());
                self.replace().await;
            }
        }
        for mut link in self.links.drain(..) {
            let _ = link.w.close().await;
            link.reader.abort();
        }
    }

    fn drop_link(&mut self, relay: PeerId) {
        if let Some(at) = self.links.iter().position(|l| l.relay == relay) {
            let link = self.links.remove(at);
            link.reader.abort();
            tracing::info!(%relay, "relay stopped carrying our stream");
            // Its subscribers move to our other relays, and say so there.
            self.subscriptions.retain(|(r, _), _| *r != relay);
            self.update_subscribers();
        }
    }

    fn update_subscribers(&self) {
        let now: HashSet<PeerId> = self.subscriptions.keys().map(|(_, peer)| *peer).collect();
        self.subscribers.send_if_modified(|set| {
            let changed = *set != now;
            *set = now;
            changed
        });
    }

    /// Finds relays for the missing links: the ones we lost first (their subscribers wait
    /// there), then others. Publishes a new ticket if the relays changed.
    async fn replace(&mut self) {
        let Some(node) = self.node.upgrade() else { return };
        let before: Vec<PeerId> = relays_of(&self.ticket.borrow().relays).into_iter().map(|(r, _)| r).collect();
        let mut candidates = relays_of(&self.ticket.borrow().relays);
        if let Ok(more) = node.replicators(&self.options).await {
            candidates.extend(more.into_iter().filter(|(r, _)| !before.contains(r)));
        }
        self.cut.retain(|_, at| at.elapsed() < CUT_AVOID);
        candidates.retain(|(r, _)| !self.cut.contains_key(r));
        // Relays apart from those still carrying the stream first.
        let book = lock(&node.relay_book).relays.clone();
        let held: BTreeSet<String> =
            self.links.iter().filter(|l| !l.mirror).flat_map(|l| relay_groups(&book, &[], &l.relay, &l.addrs)).collect();
        let candidates = crate::discovery::diversify(candidates, held, |(r, a)| relay_groups(&book, &[], r, a));
        let all = candidates.clone();
        let mut picks = Vec::new();
        for (relay, addrs) in candidates {
            if self.links.iter().filter(|l| !l.mirror).count() >= self.options.relays.max(1) {
                break;
            }
            if self.links.iter().any(|l| l.relay == relay) {
                continue;
            }
            let attached = node.attach(self.id, relay, addrs, None, &self.events_tx).await;
            picks.push((relay, attached.is_ok()));
            match attached {
                Ok(mut link) => {
                    tracing::info!(%relay, "relay carries our stream");
                    if let Some(header) = self.header.as_ref().filter(|_| link.v2)
                        && write_msg(&mut link.w, HEADER, header).await.is_err()
                    {
                        link.reader.abort();
                        continue;
                    }
                    self.links.push(link);
                }
                Err(e) => tracing::debug!(%relay, error = %e, "relay didn't take the stream"),
            }
        }
        if !picks.is_empty() {
            record_choice(&node, &all, picks);
        }
        let mut links = std::mem::take(&mut self.links);
        add_mirrors(&node, self.id, &mut links, all, self.options.mirrors, &self.events_tx).await;
        self.links = links;
        let now: Vec<PeerId> = self.links.iter().map(|l| l.relay).collect();
        if !self.links.is_empty() && now != before {
            let relays = self.links.iter().flat_map(|l| l.addrs.clone()).collect();
            self.ticket.send_modify(|t| t.relays = relays);
        }
    }
}

// --- Subscriber ---

/// What a [`Subscription`] yields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    Data(Vec<u8>),
    /// This many frames were lost before the next one (a slow link, or a relay change).
    Gap(u64),
    /// The publisher's header ([`Publication::set_header`]): first on a subscription, and again
    /// after moving to another relay.
    Header(Vec<u8>),
}

/// A stream we listen to. Ends (`None`) when the publisher ends it.
pub struct Subscription {
    rx: mpsc::Receiver<Result<Frame>>,
}

impl Subscription {
    /// The next frame; `None` once the publisher ended the stream. An error ends it too.
    pub async fn next(&mut self) -> Option<Result<Frame>> {
        self.rx.recv().await
    }
}

impl Node {
    /// Listens to the stream in `ticket`. Fails if none of its relays has the stream. If the
    /// relay goes away, tries the ticket's relays again for a minute before giving up.
    pub async fn subscribe(&self, ticket: &Ticket) -> Result<Subscription> {
        // A node can't dial itself: a relay of the ticket's listens through the others.
        let mut relays = relays_of(&ticket.relays);
        relays.retain(|(relay, _)| *relay != self.peer_id);
        if relays.is_empty() && !ticket.relays.is_empty() {
            return Err(Error::Replicate("the ticket's only relay is this node: subscribe from another one".into()));
        }
        // From a random relay of the ticket's, so subscribers spread over them.
        let start = usize::from(random::<1>()[0]) % relays.len().max(1);
        let (at, r, w) = self.subscribe_any(ticket.id, &relays, start).await?;
        let (tx, rx) = mpsc::channel(crate::WINDOW);
        let task = SubscribeTask { node: self.downgrade(), id: ticket.id, cipher: cipher(&ticket.key), relays, tx, last: None };
        rt::spawn(task.run(at, r, w));
        Ok(Subscription { rx })
    }

    /// Subscribes on the first relay that has the stream, starting at `start`.
    async fn subscribe_any(&self, id: Id, relays: &[(PeerId, Vec<Multiaddr>)], start: usize) -> Result<(usize, ReadHalf<RawStream>, WriteHalf<RawStream>)> {
        let mut last = Error::Replicate("the ticket names no relay".into());
        for i in 0..relays.len() {
            let at = (start + i) % relays.len();
            let (relay, addrs) = &relays[at];
            match rt::timeout(HANDSHAKE_TIMEOUT * 2, self.open_on(*relay, addrs, SUBSCRIBE, &id)).await {
                Ok(Ok((r, w, _))) => return Ok((at, r, w)),
                Ok(Err(e)) => last = e,
                Err(_) => last = Error::Replicate(format!("{relay} didn't answer")),
            }
        }
        Err(last)
    }
}

struct SubscribeTask {
    node: WeakNode,
    id: Id,
    cipher: ChaCha20Poly1305,
    relays: Vec<(PeerId, Vec<Multiaddr>)>,
    tx: mpsc::Sender<Result<Frame>>,
    /// The last frame's epoch and seq.
    last: Option<(u32, u64)>,
}

enum Outcome {
    Ended,
    Broken,
}

impl SubscribeTask {
    async fn run(mut self, mut at: usize, mut r: ReadHalf<RawStream>, mut w: WriteHalf<RawStream>) {
        loop {
            let relay = self.relays[at].0;
            match self.read(relay, &mut r).await {
                Some(Outcome::Ended) | None => return,
                Some(Outcome::Broken) => {
                    if let Some(node) = self.node.upgrade() {
                        cut_off(&node, relay).await;
                    }
                }
            }
            let _ = w.close().await;
            tracing::debug!(%relay, "replicate subscription broke; subscribing again");
            let since = rt::Instant::now();
            loop {
                let Some(node) = self.node.upgrade() else { return };
                if self.tx.is_closed() {
                    return;
                }
                match node.subscribe_any(self.id, &self.relays, at).await {
                    Ok((next, nr, nw)) => {
                        (at, r, w) = (next, nr, nw);
                        break;
                    }
                    Err(e) if since.elapsed() > RESUBSCRIBE_TIMEOUT => {
                        let _ = self.tx.send(Err(e)).await;
                        return;
                    }
                    Err(_) => rt::sleep(RETRY).await,
                }
            }
        }
    }

    /// Delivers frames until the stream ends or breaks; `None` if the app stopped listening or
    /// the key is wrong.
    async fn read(&mut self, relay: PeerId, r: &mut ReadHalf<RawStream>) -> Option<Outcome> {
        loop {
            let (kind, payload) = match read_msg(r).await {
                Ok(Some(msg)) => msg,
                _ => return Some(Outcome::Broken),
            };
            match kind {
                DATA => {
                    let Some((epoch, seq, data)) = open(&self.cipher, &payload) else {
                        let _ = self.tx.send(Err(Error::Replicate("a frame didn't decrypt: wrong key".into()))).await;
                        return None;
                    };
                    match self.last {
                        Some((e, s)) if e == epoch && seq <= s => continue, // seen it
                        Some((e, s)) if e == epoch && seq > s + 1 => self.tx.send(Ok(Frame::Gap(seq - s - 1))).await.ok()?,
                        _ => {}
                    }
                    self.last = Some((epoch, seq));
                    self.tx.send(Ok(Frame::Data(data))).await.ok()?;
                }
                HEADER => match open(&self.cipher, &payload) {
                    Some((_, seq, header)) if seq & HEADER_SEQ != 0 => self.tx.send(Ok(Frame::Header(header))).await.ok()?,
                    _ => {
                        let _ = self.tx.send(Err(Error::Replicate("a header didn't decrypt: wrong key".into()))).await;
                        return None;
                    }
                },
                PAY => pay(&self.node, relay, &payload),
                END => return Some(Outcome::Ended),
                _ => return Some(Outcome::Broken),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn canaries_blame_a_relay_only_next_to_a_clean_one() {
        let (a, b, c) = (PeerId::random(), PeerId::random(), PeerId::random());
        assert_eq!(judge(&[(a, Some((100, 0))), (b, Some((90, 10))), (c, None)]), vec![(a, true), (b, false)]);
        assert!(judge(&[(a, Some((90, 10))), (b, Some((80, 20)))]).is_empty(), "both lost frames: our side");
        assert!(judge(&[(a, Some((0, 0))), (b, Some((0, 3)))]).is_empty(), "nothing delivered");
    }

    use super::*;

    #[test]
    fn tickets_round_trip_and_reject_garbage() {
        let relay = PeerId::random();
        let addr: Multiaddr = format!("/ip4/1.2.3.4/tcp/4001/p2p/{relay}").parse().unwrap();
        let ticket = Ticket { publisher: PeerId::random(), id: random(), key: random(), relays: vec![addr] };
        let encoded = ticket.encode();
        assert!(encoded.starts_with("rts1."));
        assert_eq!(Ticket::decode(&encoded).unwrap(), ticket);
        assert!(Ticket::decode("rtc1.abc").is_err());
        let no_relay = Ticket { relays: vec!["/ip4/1.2.3.4/tcp/1".parse().unwrap()], ..ticket.clone() };
        assert!(Ticket::decode(&no_relay.encode()).is_err());
        assert!(!format!("{ticket:?}").contains(&format!("{:?}", ticket.key)), "the key stays out of Debug");
    }

    #[test]
    fn frames_open_only_with_their_key() {
        let key = random();
        let sealed = seal(&cipher(&key), 7, 42, b"opus");
        assert_eq!(sealed.len(), 4 + OVERHEAD);
        assert_eq!(open(&cipher(&key), &sealed), Some((7, 42, b"opus".to_vec())));
        assert_eq!(open(&cipher(&random()), &sealed), None);
        let mut tampered = sealed.clone();
        tampered[0] ^= 1; // the nonce is authenticated too
        assert_eq!(open(&cipher(&key), &tampered), None);
    }

    #[test]
    fn rooms_move_through_their_phases_in_one_place() {
        let pause = || std::thread::sleep(Duration::from_millis(2));
        let limits = ReplicateLimits { grace: Duration::ZERO, unpaid_grace: Duration::ZERO, ..ReplicateLimits::default() };
        let mut hub = Hub { limits, rooms: HashMap::new(), queued: Arc::default(), bucket: (0.0, rt::Instant::now()) };
        let (id, publisher) = ([2; 16], PeerId::random());
        let (out, mut to_publisher) = mpsc::unbounded_channel();
        assert_eq!(hub.open(id, publisher, &out, Opening::Create), Ok(0));
        assert_eq!(to_publisher.try_recv().unwrap().0, OK);
        assert_eq!(hub.open(id, PeerId::random(), &out, Opening::Create), Err("taken"), "someone else's room");
        assert_eq!(hub.open(id, publisher, &out, Opening::Mirror), Err("taken"), "a mirror never takes a room over");
        let queue = Arc::new(Queue { peer: PeerId::random(), v2: true, state: Mutex::default(), notify: Notify::new() });
        hub.rooms.get_mut(&id).unwrap().subscribers.push(queue.clone());

        assert_eq!(hub.frame(&id, 0, DATA, vec![1], Credit::Ok), Verdict::Forwarded);
        assert_eq!(hub.frame(&id, 0, DATA, vec![2], Credit::Out), Verdict::Dropped, "out of credit: dropped at first");
        assert!(matches!(hub.rooms[&id].phase, Phase::Unpaid { .. }));
        assert_eq!(hub.frame(&id, 0, DATA, vec![3], Credit::Low), Verdict::Forwarded, "paid: live again");
        assert_eq!(hub.rooms[&id].phase, Phase::Live);

        hub.publisher_left(&id, 0, true);
        assert!(matches!(hub.rooms[&id].phase, Phase::Away { .. }));
        // The publisher comes back: a new generation, and the old one's frames stop.
        assert_eq!(hub.open(id, publisher, &out, Opening::Create), Ok(1));
        assert_eq!(hub.frame(&id, 0, DATA, vec![4], Credit::Ok), Verdict::Stop);
        assert_eq!(hub.rooms[&id].phase, Phase::Live);

        while to_publisher.try_recv().is_ok() {}
        assert_eq!(hub.frame(&id, 1, DATA, vec![5], Credit::Out), Verdict::Dropped);
        pause();
        assert_eq!(hub.frame(&id, 1, DATA, vec![6], Credit::Out), Verdict::Cut, "out of credit past the grace");
        assert_eq!(to_publisher.try_recv().unwrap(), (ERROR, b"unpaid".to_vec()));
        assert!(!hub.rooms.contains_key(&id));
        let state = lock_queue(&queue);
        assert!(state.broken && !state.ended, "subscribers look elsewhere instead of hearing END");
        drop(state);

        // A room whose publisher broke away ends after `grace`.
        assert_eq!(hub.open(id, publisher, &out, Opening::Create), Ok(0));
        hub.publisher_left(&id, 0, true);
        pause();
        assert_eq!(hub.expired(), vec![id]);
    }

    #[test]
    fn full_queues_drop_their_oldest_frames() {
        let limits = ReplicateLimits { queue_frames: 3, max_queued: 1000, ..ReplicateLimits::default() };
        let mut hub = Hub { limits, rooms: HashMap::new(), queued: Arc::default(), bucket: (0.0, rt::Instant::now()) };
        let queue = Arc::new(Queue { peer: PeerId::random(), v2: true, state: Mutex::default(), notify: Notify::new() });
        let id = [1; 16];
        let room = Room { subscribers: vec![queue.clone()], ..Room::new(PeerId::random(), mpsc::unbounded_channel().0) };
        hub.rooms.insert(id, room);
        for i in 0..5u8 {
            hub.push(&id, DATA, vec![i; 100].into());
        }
        let firsts: Vec<u8> = lock_queue(&queue).frames.iter().map(|(_, f)| f[0]).collect();
        assert_eq!(firsts, vec![2, 3, 4], "the oldest went");
        assert_eq!(hub.queued.load(Ordering::Relaxed), 300);
        // The relay-wide cap: 1000 bytes, so a 950-byte frame leaves only itself.
        hub.push(&id, DATA, vec![9; 950].into());
        assert_eq!(lock_queue(&queue).frames.len(), 1);
        assert_eq!(hub.queued.load(Ordering::Relaxed), 950);
        hub.end(&id);
        assert!(lock_queue(&queue).ended);
    }
}
