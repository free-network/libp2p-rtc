//! Automatic relay use: a book of known relays (bootstrap list + announcements), staying in
//! touch with a few of them, holding reservations while we aren't publicly reachable, and buying
//! credit with proof-of-work when it runs low. See PROTOCOL.md, "Node behaviour".

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use crate::rt::{SystemTime, UNIX_EPOCH};

use libp2p::multiaddr::Protocol;
use libp2p::{Multiaddr, PeerId};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::{lock, Event, Load, Node, RelayLimits, Shared, WeakNode};

/// Relays the node starts from: the free-network public relays. Their identities are persistent,
/// so the addresses are stable. Kept in every [`RelayBook`] for good.
#[cfg(not(target_arch = "wasm32"))]
pub const BOOTSTRAP_RELAYS: &[&str] = &[
    "/ip4/65.21.82.174/udp/4001/quic-v1/p2p/12D3KooWSmjaPQihdewZJfqxdDP2GMBmgSZrWw3SVwX2yKdy7USt",
    "/ip4/164.132.57.192/udp/4001/quic-v1/p2p/12D3KooWLu2ouvLe4qD3mLVod4JnY1Uxa2D2ZWimxt7wKoiQBFuB",
];
/// Browsers reach the same relay over secure websockets, on its nodetrust name and certificate.
#[cfg(target_arch = "wasm32")]
pub const BOOTSTRAP_RELAYS: &[&str] = &[
    "/dns4/ip4-65-21-82-174.nt.libp2p-nodetrust.dev/tcp/4443/tls/ws/p2p/12D3KooWSmjaPQihdewZJfqxdDP2GMBmgSZrWw3SVwX2yKdy7USt",
];

/// Relays we haven't heard of or reached for this long are forgotten (bootstrap ones never are).
const FORGET_AFTER: Duration = Duration::from_secs(7 * 24 * 60 * 60);
/// Relays we've failed to reach for this long, without a success in between, are forgotten even
/// while they're still announced (bootstrap ones never are).
const GIVE_UP_AFTER: Duration = Duration::from_secs(24 * 60 * 60);
/// After a failed dial or reservation a relay is left alone for this long, doubling per further
/// failure up to `BACKOFF_MAX`.
const BACKOFF_FIRST: Duration = Duration::from_secs(30);
const BACKOFF_MAX: Duration = Duration::from_secs(60 * 60);
/// While we hold fewer reservations than we want, failing relays are tried again this soon at the
/// latest, and connected peers are asked for relays we don't know at most every `ASK_EVERY`.
const BACKOFF_MAX_SHORT: Duration = Duration::from_secs(5 * 60);
const ASK_EVERY: Duration = Duration::from_secs(60);
/// Without a connection to the internet for longer than this (offline, or not running), we count
/// ourselves as having been offline: see [`RelayBook::online`].
const OFFLINE_AFTER: Duration = Duration::from_secs(60);
/// How many relays to stay connected to, to hear announcements and have reservations ready.
const STAY_CONNECTED: usize = 3;
const TICK: Duration = Duration::from_secs(10);
/// How often each reservation is tested by default, plus up to a third more at random (I2P
/// randomizes its tunnel tests the same way, so they don't line up).
const TEST_EVERY: Duration = Duration::from_secs(10 * 60);
/// Most relays we take from announcements per subnet or family (plans/relay-selection.md, §1);
/// bootstrap relays and relays we've reached don't count against it.
const PER_GROUP: usize = 4;
/// A `Severe` load announced longer ago than this counts as `Moderate`: it may be stale (I2P
/// treats an old `E` cap as `D` the same way).
const SEVERE_FOR: Duration = Duration::from_secs(5 * 60);
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(30);

/// Settings for [`crate::Config::auto_relay`].
#[derive(Debug, Clone)]
pub struct AutoRelay {
    /// Relay addresses to start from, each ending in `/p2p/<relay id>`.
    pub bootstrap: Vec<Multiaddr>,
    /// Relays from a previous run (see [`Node::relay_book`]); persist it to keep them.
    pub book: RelayBook,
    /// Reservations to hold while we aren't publicly reachable.
    pub reservations: usize,
    /// How often to test that each relay we're reserved on carries circuits to us, through a
    /// peer we're directly connected to (plans/relay-selection.md, §4); `None` never does.
    pub test_every: Option<Duration>,
}

impl Default for AutoRelay {
    fn default() -> Self {
        Self {
            bootstrap: BOOTSTRAP_RELAYS.iter().map(|a| a.parse().expect("valid bootstrap address")).collect(),
            book: RelayBook::default(),
            reservations: 2,
            test_every: Some(TEST_EVERY),
        }
    }
}

/// Relays we know of.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RelayBook {
    pub relays: HashMap<PeerId, KnownRelay>,
    /// Unix seconds when we last had a connection to a public address (LAN peers don't count).
    #[serde(default)]
    pub online_at: u64,
    /// The latest relay choices, newest last, at most [`DECISIONS`]; not persisted.
    #[serde(skip)]
    pub decisions: VecDeque<Decision>,
}

/// Most relay choices kept (see [`RelayBook::decisions`]).
const DECISIONS: usize = 50;
/// Candidates recorded per choice.
const DECISION_CANDIDATES: usize = 8;

/// A relay choice the node made, with what it chose from and how it went: to see whether the
/// ranking picks well before changing it (plans/relay-selection.md, §6, after freenet-core's
/// `RoutingDecisionInfo`).
#[derive(Debug, Clone, Serialize)]
pub struct Decision {
    /// Unix seconds.
    pub at: u64,
    /// `reserve` (a reservation) or `stream` (a replicator stream's relay).
    pub kind: &'static str,
    /// The best candidates, in the order they were tried, with what ranked them.
    pub candidates: Vec<Ranked>,
    /// The relays tried, and how each went.
    pub picks: Vec<Pick>,
}

/// A candidate relay and its rank keys, as far as they were known.
#[derive(Debug, Clone, Serialize)]
pub struct Ranked {
    pub relay: PeerId,
    /// Failing, out of proof-of-work budget this hour, or demoted: ranks after the rest.
    pub behind: bool,
    pub load: Load,
    /// Bytes of credit left with it.
    pub credit: Option<i64>,
    pub rtt_ms: Option<u64>,
    /// Its subnets and family (see `discovery::groups`).
    pub groups: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Pick {
    pub relay: PeerId,
    /// Whether it worked; `None` while in flight.
    pub ok: Option<bool>,
    /// For one that worked, once it ended: how long the reservation held, or for a stream, how
    /// long we stayed connected to the relay.
    pub held_secs: Option<u64>,
    /// For one that worked: the bytes the relay carried for us since it was picked (circuits
    /// and streams with it, both ways), and their average rate, kept up to date until it ends.
    pub bytes: Option<u64>,
    pub bytes_per_sec: Option<u64>,
    /// What the relay had carried for us when it was picked.
    #[serde(skip)]
    pub(crate) baseline: u64,
}

impl Pick {
    /// `relay`, picked when it had carried `baseline` bytes for us (see `Meter::through`).
    pub(crate) fn new(relay: PeerId, ok: Option<bool>, baseline: u64) -> Pick {
        Pick { relay, ok, held_secs: None, bytes: None, bytes_per_sec: None, baseline }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct KnownRelay {
    /// Dialable addresses, each ending in `/p2p/<relay id>`.
    pub addrs: Vec<Multiaddr>,
    /// From its latest announcement.
    pub limits: Option<RelayLimits>,
    /// Unix seconds of its latest announcement, and of our latest connection to it.
    pub last_seen: u64,
    pub last_reachable: u64,
    #[serde(default)]
    pub bootstrap: bool,
    /// Failed dials or reservations since the last successful one; Unix seconds of the latest
    /// failure and of the first in this run.
    #[serde(default)]
    pub failures: u32,
    #[serde(default)]
    pub last_failed: u64,
    #[serde(default)]
    pub failing_since: u64,
    /// How the relay has treated us (see [`RelayScore`]).
    #[serde(default)]
    pub score: RelayScore,
    /// Blocked by the user ([`Node::block_relay`]): never used, never forgotten.
    #[serde(default)]
    pub blocked: bool,
    /// The total weight of the flags against it from peers we trust (plans/trust.md, layer 3),
    /// brought up to date every upkeep tick.
    #[serde(skip)]
    pub flagged_by: f64,
    /// How full it said it was, and when (unix seconds; its announcement's timestamp).
    #[serde(default)]
    pub load: Load,
    #[serde(default)]
    pub load_at: u64,
    /// Its operator family's id, from its announcement (checked).
    #[serde(default)]
    pub family: Option<PeerId>,
}

/// What a relay did to us, scored (plans/trust.md, layer 1): good and bad events, each weighing
/// half as much after [`SCORE_HALF_LIFE`].
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RelayScore {
    pub good: f64,
    pub bad: f64,
    /// Unix seconds the weights were last brought up to date.
    pub updated: u64,
    /// Unix seconds of the first bad event since the score was last at least 0.5: a relay is
    /// flagged only for misbehaviour spread over [`FLAG_SPREAD`].
    pub bad_since: u64,
}

/// How much a bad event weighs, by kind.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Bad {
    /// Refused while we could reach it: could be load.
    Refused,
    /// Failed while we could reach it.
    Failed,
    /// Took something without giving what it promised (proof-of-work not credited).
    Cheated,
}

impl Bad {
    fn weight(self) -> f64 {
        match self {
            Bad::Refused => 0.5,
            Bad::Failed => 1.0,
            Bad::Cheated => 3.0,
        }
    }
}

/// Where a relay stands with us.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Standing {
    Good,
    /// Ranks after every other relay.
    Demoted,
    /// Not used until its score recovers.
    Flagged,
    /// Peers we trust flagged it, with a total weight of at least 1: not used, unless our own
    /// experience with it is clearly good.
    Avoided,
    /// Blocked by the user.
    Blocked,
}

const SCORE_HALF_LIFE: Duration = Duration::from_secs(3 * 24 * 60 * 60);
const FLAG_SPREAD: Duration = Duration::from_secs(60 * 60);
/// Below this score, with at least this much evidence, a relay is demoted; below the second pair,
/// flagged.
const DEMOTE_BELOW: (f64, f64) = (0.5, 10.0);
const FLAG_BELOW: (f64, f64) = (0.2, 20.0);
/// Our own experience with a relay this good (score, evidence) outweighs trusted peers' flags:
/// they only demote it.
const CLEARLY_GOOD: (f64, f64) = (0.8, 20.0);

impl RelayScore {
    fn decay(&mut self, now: u64) {
        let factor = 0.5f64.powf(now.saturating_sub(self.updated) as f64 / SCORE_HALF_LIFE.as_secs_f64());
        (self.good, self.bad, self.updated) = (self.good * factor, self.bad * factor, now);
    }

    fn record(&mut self, now: u64, good: f64, bad: f64) {
        self.decay(now);
        (self.good, self.bad) = (self.good + good, self.bad + bad);
        if bad > 0.0 && self.bad_since == 0 {
            self.bad_since = now;
        }
        if self.value() >= 0.5 {
            self.bad_since = 0;
        }
    }

    /// Between 0 (bad) and 1 (good); 0.5 for a relay we know nothing about.
    pub fn value(&self) -> f64 {
        (self.good + 1.0) / (self.good + self.bad + 2.0)
    }

    /// How much there is to go on, in events' weight.
    pub fn evidence(&self) -> f64 {
        self.good + self.bad
    }

    fn clearly_good(&self, now: u64) -> bool {
        let mut current = self.clone();
        current.decay(now);
        current.value() > CLEARLY_GOOD.0 && current.evidence() >= CLEARLY_GOOD.1
    }

    fn standing(&self, now: u64) -> Standing {
        let mut current = self.clone();
        current.decay(now);
        let (value, evidence) = (current.value(), current.evidence());
        let spread = current.bad_since > 0 && now >= current.bad_since + FLAG_SPREAD.as_secs();
        if value < FLAG_BELOW.0 && evidence >= FLAG_BELOW.1 && spread {
            Standing::Flagged
        } else if value < DEMOTE_BELOW.0 && evidence >= DEMOTE_BELOW.1 {
            Standing::Demoted
        } else {
            Standing::Good
        }
    }
}

impl KnownRelay {
    /// Its subnets and family: relays sharing one aren't used together where we can help it.
    pub(crate) fn groups(&self) -> BTreeSet<String> {
        let mut groups = crate::discovery::groups(&self.addrs);
        groups.extend(self.family.map(crate::discovery::family_group));
        groups
    }

    /// How full it is, as far as we know: an old `Severe` counts as `Moderate`.
    pub fn load_now(&self) -> Load {
        match self.load {
            Load::Severe if now() > self.load_at + SEVERE_FOR.as_secs() => Load::Moderate,
            load => load,
        }
    }

    /// Where the relay stands with us now: our own measurements, then the flags of peers we
    /// trust (any demotes; a total weight of 1 avoids, unless we know it clearly good).
    pub fn standing(&self) -> Standing {
        let now = now();
        match self.score.standing(now) {
            _ if self.blocked => Standing::Blocked,
            Standing::Flagged => Standing::Flagged,
            _ if self.flagged_by >= 1.0 && !self.score.clearly_good(now) => Standing::Avoided,
            Standing::Demoted => Standing::Demoted,
            _ if self.flagged_by > 0.0 => Standing::Demoted,
            standing => standing,
        }
    }

    /// Flagged, avoided or blocked: we don't reserve on it or publish through it.
    pub fn avoided(&self) -> bool {
        matches!(self.standing(), Standing::Flagged | Standing::Avoided | Standing::Blocked)
    }

    /// The flag we publish about it, from our own measurements and blocks only (never passing
    /// on others' flags): `None` if it's in good standing with us.
    fn own_flag(&self) -> Option<crate::FlagKind> {
        if self.blocked {
            Some(crate::FlagKind::Blocked)
        } else if self.score.standing(now()) == Standing::Flagged {
            Some(crate::FlagKind::Scored)
        } else {
            None
        }
    }

    fn failed(&mut self, at: u64) {
        if self.failures == 0 {
            self.failing_since = at;
        }
        self.failures += 1;
        self.last_failed = at;
    }

    fn succeeded(&mut self, at: u64) {
        self.last_reachable = at;
        self.failures = 0;
        self.failing_since = 0;
    }

    fn backing_off(&self, at: u64) -> bool {
        self.backing_off_at_most(at, BACKOFF_MAX)
    }

    fn backing_off_at_most(&self, at: u64, max: Duration) -> bool {
        let backoff = (BACKOFF_FIRST.as_secs() << (self.failures.saturating_sub(1)).min(16)).min(max.as_secs());
        self.failures > 0 && at < self.last_failed + backoff
    }
}

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

impl RelayBook {
    pub(crate) fn decided(&mut self, decision: Decision) {
        self.decisions.push_back(decision);
        while self.decisions.len() > DECISIONS {
            self.decisions.pop_front();
        }
    }

    /// How picking `relay` for `kind` went, on the newest choice still waiting to hear.
    pub(crate) fn went(&mut self, kind: &str, relay: &PeerId, ok: bool) {
        let pick = self.decisions.iter_mut().rev().filter(|d| d.kind == kind).flat_map(|d| d.picks.iter_mut()).find(|p| p.relay == *relay && p.ok.is_none());
        if let Some(pick) = pick {
            pick.ok = Some(ok);
        }
    }

    /// Brings picks that worked and haven't ended up to date: the bytes each relay carried since
    /// (`through`, as `Meter::through` counts them) and their rate; a reservation gone from
    /// `reserved`, or a stream's relay gone from `connected`, ends with how long it lasted.
    fn carried(&mut self, reserved: &HashSet<PeerId>, connected: &HashSet<PeerId>, through: impl Fn(&PeerId) -> u64, now: u64) {
        for d in self.decisions.iter_mut() {
            let live = if d.kind == "reserve" { reserved } else { connected };
            let secs = now.saturating_sub(d.at);
            for p in d.picks.iter_mut().filter(|p| p.ok == Some(true) && p.held_secs.is_none()) {
                let bytes = through(&p.relay).saturating_sub(p.baseline);
                (p.bytes, p.bytes_per_sec) = (Some(bytes), Some(bytes / secs.max(1)));
                if !live.contains(&p.relay) {
                    p.held_secs = Some(secs);
                }
            }
        }
    }

    /// A candidate as a choice records it, from what we know of it: its standing and load, and
    /// with `ledger` and `rtt`, its credit and round-trip time.
    pub(crate) fn ranked(&self, relay: PeerId, ledger: Option<&crate::metering::Ledger>, rtt: Option<u64>) -> Ranked {
        let known = self.relays.get(&relay);
        let (behind, credit) = match (known, ledger) {
            (Some(k), Some(ledger)) => rank_key(&relay, k, ledger),
            (Some(k), None) => (k.failures > 0 || k.standing() == Standing::Demoted, None),
            (None, _) => (false, None),
        };
        Ranked {
            relay,
            behind,
            load: known.map_or(Load::None, KnownRelay::load_now),
            credit: credit.map(|c| c.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64),
            rtt_ms: rtt,
            groups: known.map(|k| k.groups().into_iter().collect()).unwrap_or_default(),
        }
    }

    /// Scores something `relay` did to us, if it's a relay we know.
    pub(crate) fn record(&mut self, relay: &PeerId, outcome: Result<(), Bad>) {
        if let Some(known) = self.relays.get_mut(relay) {
            let (good, bad) = match outcome {
                Ok(()) => (1.0, 0.0),
                Err(bad) => (0.0, bad.weight()),
            };
            known.score.record(now(), good, bad);
            if known.standing() == Standing::Flagged {
                tracing::warn!(%relay, score = known.score.value(), "flagging a relay that keeps failing us");
            }
        }
    }

    /// Whether we already know [`PER_GROUP`] relays from announcements that share a subnet or the
    /// family of `announced`.
    fn crowded(&self, announced: &crate::AnnouncedRelay) -> bool {
        let candidate = KnownRelay { addrs: announced.addrs.clone(), family: announced.family, ..KnownRelay::default() };
        let groups = candidate.groups();
        let peers = self.relays.iter().filter(|(r, k)| {
            **r != announced.relay && !k.bootstrap && k.last_reachable == 0 && !k.groups().is_disjoint(&groups)
        });
        peers.count() >= PER_GROUP
    }

    fn add_bootstrap(&mut self, addr: &Multiaddr) {
        let Some(Protocol::P2p(relay)) = addr.iter().last() else {
            tracing::warn!(%addr, "ignoring a bootstrap relay without /p2p/<id>");
            return;
        };
        let entry = self.relays.entry(relay).or_default();
        entry.bootstrap = true;
        if !entry.addrs.contains(addr) {
            entry.addrs.push(addr.clone());
        }
    }

    /// Called while we reach the internet. Coming back from offline (or from not running), relay
    /// failures in the gap were likely ours: end every backoff to reconnect at once, and don't
    /// count the gap towards forgetting anyone.
    fn online(&mut self, now: u64) {
        let gap = now.saturating_sub(self.online_at);
        if self.online_at > 0 && gap > OFFLINE_AFTER.as_secs() {
            tracing::info!(offline_secs = gap, "back online; retrying every relay");
            for r in self.relays.values_mut() {
                (r.failures, r.failing_since) = (0, 0);
                r.last_seen = (r.last_seen + gap).min(now);
                r.last_reachable = (r.last_reachable + gap).min(now);
            }
        }
        self.online_at = now;
    }

    fn forget_stale(&mut self) {
        let now = now();
        let (cutoff, give_up) = (now.saturating_sub(FORGET_AFTER.as_secs()), now.saturating_sub(GIVE_UP_AFTER.as_secs()));
        self.relays.retain(|_, r| {
            r.bootstrap || r.blocked || (r.last_seen.max(r.last_reachable) >= cutoff && !(r.failures > 0 && r.failing_since <= give_up))
        });
    }
}

impl Node {
    /// The relays this node knows, to persist and pass back in [`AutoRelay::book`] next run.
    /// Empty without [`crate::Config::auto_relay`].
    pub fn relay_book(&self) -> RelayBook {
        lock(&self.relay_book).clone()
    }

    /// Blocks `relay` (never reserved on or published through, and disconnected now), or unblocks
    /// it. Kept in the [`RelayBook`], so persist that.
    pub async fn block_relay(&self, relay: PeerId, blocked: bool) -> crate::Result<()> {
        lock(&self.relay_book).relays.entry(relay).or_default().blocked = blocked;
        if blocked {
            self.disconnect(relay).await?;
        }
        Ok(())
    }
}

/// Runs the manager between the event loop and the app: it watches every event, then forwards it.
pub(crate) fn spawn(
    node: WeakNode,
    config: AutoRelay,
    events: mpsc::UnboundedReceiver<Event>,
    app: mpsc::UnboundedSender<Event>,
    tests: crate::relaytest::Pending,
) {
    {
        let mut book = lock(&node.relay_book);
        *book = config.book;
        for addr in &config.bootstrap {
            book.add_bootstrap(addr);
        }
    }
    let manager = Manager {
        node,
        target: config.reservations,
        busy: Arc::default(),
        asked: None,
        test_every: config.test_every,
        next_test: HashMap::new(),
        tests,
    };
    crate::rt::spawn(manager.run(events, app));
}

struct Manager {
    node: WeakNode,
    target: usize,
    /// Relays with a dial, reservation or purchase in flight.
    busy: Shared<HashSet<PeerId>>,
    /// When we last asked peers for relays.
    asked: Option<crate::rt::Instant>,
    test_every: Option<Duration>,
    /// When to test each reservation next.
    next_test: HashMap<PeerId, crate::rt::Instant>,
    tests: crate::relaytest::Pending,
}

impl Manager {
    async fn run(mut self, mut events: mpsc::UnboundedReceiver<Event>, app: mpsc::UnboundedSender<Event>) {
        let mut tick = crate::rt::interval(TICK);
        loop {
            tokio::select! {
                event = events.recv() => match event {
                    Some(event) => {
                        // A relay we just reached, or one we hadn't heard of: act on it now.
                        if self.observe(&event) {
                            tick.reset_immediately();
                        }
                        let _ = app.send(event); // the app may not want events
                    }
                    None => return, // the node shut down
                },
                _ = tick.tick() => {
                    let Some(node) = self.node.upgrade() else { return };
                    if let Err(e) = self.maintain(&node).await {
                        tracing::debug!(error = %e, "relay upkeep failed");
                    }
                }
            }
        }
    }

    /// Notes what `event` says about relays; `true` if it's a relay we connected to or hadn't
    /// heard of, which is worth looking at reservations again for.
    fn observe(&mut self, event: &Event) -> bool {
        let mut book = lock(&self.node.relay_book);
        match event {
            Event::RelayAnnounced(announced) => {
                let new = book.relays.get(&announced.relay).is_none_or(|k| k.addrs.is_empty());
                if new && book.crowded(announced) {
                    tracing::debug!(relay = %announced.relay, "not taking a relay: its subnet or family has enough");
                    return false;
                }
                let entry = book.relays.entry(announced.relay).or_default();
                entry.addrs.clone_from(&announced.addrs);
                entry.limits = Some(announced.limits.clone());
                (entry.load, entry.load_at, entry.family) = (announced.load, announced.seq, announced.family);
                entry.last_seen = now();
                new
            }
            // Reachable after all (it may have restarted, or our network changed): end its backoff.
            Event::Connected { peer, .. } | Event::Reserved { relay: peer, .. } => match book.relays.get_mut(peer) {
                Some(entry) => {
                    entry.succeeded(now());
                    matches!(event, Event::Connected { .. })
                }
                None => false,
            },
            _ => false,
        }
    }

    async fn maintain(&mut self, node: &Node) -> crate::Result<()> {
        let status = node.status().await?;
        // Re-checked every tick: confirmed addresses expire, e.g. when we move networks.
        let reachable = node.listen_and_external_addrs().await?.1.iter().any(crate::discovery::reachable);
        let connected: HashSet<PeerId> = status.connections.iter().map(|c| c.peer).collect();
        let rtt: HashMap<PeerId, u64> = status.connections.iter().filter_map(|c| Some((c.peer, c.rtt_ms?))).collect();
        let online = online(&status.connections);
        let reserved: HashSet<PeerId> = status.reservations.iter().copied().collect();
        let now = now();
        // Trusted peers' flags into the book; our own flags out to the network.
        let flags: Vec<Vec<u8>> = {
            let mut book = lock(&self.node.relay_book);
            let mut wot = lock(&self.node.wot);
            let mut flags = Vec::new();
            for (relay, known) in book.relays.iter_mut() {
                known.flagged_by = wot.flags_against(relay).iter().map(|(_, w)| w).sum();
                let mut score = known.score.clone();
                score.decay(now);
                if let Some(flag) = wot.own_flag(*relay, known.own_flag(), score.value(), score.evidence(), Vec::new()) {
                    flags.push(flag);
                }
            }
            flags
        };
        for flag in flags {
            node.command(crate::Command::PublishFlag(flag)).await?;
        }
        let candidates = {
            let mut book = lock(&self.node.relay_book);
            // Offline, every relay looks dead: judge them only while we reach the internet.
            if online {
                book.online(now);
                book.forget_stale();
            }
            let meter = lock(&self.node.meter);
            book.carried(&reserved, &connected, |r| meter.through(r), now);
            drop(meter);
            let ledger = lock(&self.node.ledger);
            rank(&book, &ledger, &rtt, node.peer_id())
        };
        // Reserve first: reserving dials the relay itself, and a dial of ours racing it makes the
        // relay client give up on the reservation.
        if !reachable && reserved.len() < self.target {
            let missing = self.target - reserved.len();
            // Short of reservations: failing relays get another chance sooner. Nearly full relays
            // get none, and relays sharing a subnet or family with one we hold come last.
            let wanted = to_reserve(&candidates, &reserved, missing, |r, k| self.idle(r) && !k.backing_off_at_most(now, BACKOFF_MAX_SHORT));
            // Too few relays we could use: ask our peers for ones we don't know.
            let in_flight = candidates.iter().filter(|(r, _)| !reserved.contains(r) && !self.idle(r)).count();
            if wanted.len() + in_flight < missing && !connected.is_empty() && self.asked.is_none_or(|at| at.elapsed() >= ASK_EVERY) {
                let asked = node.ask_for_relays().await?;
                if asked > 0 {
                    self.asked = Some(crate::rt::Instant::now());
                    tracing::debug!(asked, reserved = reserved.len(), "too few relays to reserve on; asked peers for more");
                }
            }
            if !wanted.is_empty() {
                let ledger = lock(&self.node.ledger).clone();
                let picks: Vec<Pick> = {
                    let meter = lock(&self.node.meter);
                    wanted.iter().map(|(r, _)| Pick::new(*r, None, meter.through(r))).collect()
                };
                let mut book = lock(&self.node.relay_book);
                let ranked = candidates.iter().filter(|(r, _)| !reserved.contains(r)).take(DECISION_CANDIDATES);
                let decision = Decision {
                    at: now,
                    kind: "reserve",
                    candidates: ranked.map(|(r, _)| book.ranked(*r, Some(&ledger), rtt.get(r).copied())).collect(),
                    picks,
                };
                book.decided(decision);
            }
            for (relay, known) in wanted {
                let known = known.clone();
                self.attempt(node, *relay, true, |node, relay| async move { reserve(&node, relay, &known).await });
            }
        }

        // Offline, helpers can't reach the relay either: they say so, which gives no verdict.
        self.test_reservations(node, &status, &candidates);

        // Stay in touch with a few relays: announcements reach us through them.
        let in_touch = candidates.iter().filter(|(r, _)| connected.contains(r) || !self.idle(r)).count();
        let unreached = candidates.iter().filter(|(r, k)| !connected.contains(r) && self.idle(r) && !k.backing_off(now));
        for (relay, known) in unreached.take(STAY_CONNECTED.saturating_sub(in_touch)).collect::<Vec<_>>() {
            let addrs = known.addrs.clone();
            self.attempt(node, *relay, true, |node, relay| async move { node.dial(relay, addrs).await });
        }

        // Pay off what we owe any connected relay with proof-of-work.
        let owed: Vec<(PeerId, u64)> = {
            let ledger = lock(&self.node.ledger);
            candidates
                .iter()
                .filter(|(r, _)| connected.contains(r) && self.idle(r))
                // Only relays with terms sell credit.
                .filter(|(_, k)| k.limits.is_some())
                .filter(|(r, _)| !ledger.pow_budget_spent(r, crate::metering::unix_hour()))
                .map(|(r, _)| (*r, ledger.debt(r)))
                .filter(|(_, debt)| *debt > 0)
                .collect()
        };
        for (relay, debt) in owed {
            self.attempt(node, relay, false, move |node, relay| async move { buy(&node, relay, debt).await });
        }
        Ok(())
    }

    /// Tests the reservations that are due (see [`crate::relaytest`]): a pass is a good event for
    /// the relay, a failure two helpers agree on a bad one. A relay carrying a circuit to or from
    /// us right now is plainly working and isn't tested (I2P skips tunnels with recent traffic).
    fn test_reservations(&mut self, node: &Node, status: &crate::Status, candidates: &[(PeerId, KnownRelay)]) {
        let Some(every) = self.test_every else { return };
        let now = crate::rt::Instant::now();
        let reserved: HashSet<PeerId> = status.reservations.iter().copied().collect();
        self.next_test.retain(|r, _| reserved.contains(r));
        for (relay, known) in candidates.iter().filter(|(r, _)| reserved.contains(r)) {
            let jitter = Duration::from_millis(crate::random_u64() % (every.as_millis() as u64 / 3).max(1));
            let due = *self.next_test.entry(*relay).or_insert(now + every + jitter);
            let carrying = status.connections.iter().any(|c| c.kind == crate::ConnectionKind::Relayed { relay: *relay });
            if due > now || !self.idle(relay) {
                continue;
            }
            self.next_test.insert(*relay, now + every + jitter);
            if carrying {
                continue;
            }
            let Some(circuit) = known
                .addrs
                .iter()
                .find(|a| !a.iter().any(|p| matches!(p, Protocol::Onion3(_))))
                .map(|a| a.clone().with(Protocol::P2pCircuit).with(Protocol::P2p(node.peer_id())))
            else {
                continue;
            };
            // Helpers: peers we're directly connected to, in other subnets than the relay first.
            let mut seen = HashSet::new();
            let direct: Vec<_> = status
                .connections
                .iter()
                .filter(|c| c.kind == crate::ConnectionKind::Direct && c.peer != *relay && seen.insert(c.peer))
                .collect();
            let helpers: Vec<PeerId> = crate::discovery::diversify(direct, known.groups(), |c| crate::discovery::groups([&c.addr]))
                .into_iter()
                .map(|c| c.peer)
                .take(4)
                .collect();
            if helpers.is_empty() {
                continue;
            }
            let tests = self.tests.clone();
            self.attempt(node, *relay, false, move |node, relay| async move {
                let verdict = crate::relaytest::test(&node, &tests, relay, circuit, &helpers).await;
                tracing::debug!(%relay, ?verdict, "tested a reservation");
                match verdict {
                    Some(true) => lock(&node.relay_book).record(&relay, Ok(())),
                    Some(false) => lock(&node.relay_book).record(&relay, Err(Bad::Failed)),
                    None => {}
                }
                Ok(())
            });
        }
    }

    fn idle(&self, relay: &PeerId) -> bool {
        !lock(&self.busy).contains(relay)
    }

    /// Runs `work` for `relay` in the background, one thing per relay at a time. With `reach`,
    /// its outcome tells whether the relay is reachable and usable (a dial or reservation).
    fn attempt<F, Fut>(&self, node: &Node, relay: PeerId, reach: bool, work: F)
    where
        F: FnOnce(Node, PeerId) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = crate::Result<()>> + Send,
    {
        lock(&self.busy).insert(relay);
        let (node, book, busy) = (node.clone(), node.relay_book.clone(), self.busy.clone());
        crate::rt::spawn(async move {
            let ok = match crate::rt::timeout(ATTEMPT_TIMEOUT * 2, work(node, relay)).await {
                Ok(Ok(())) => true,
                Ok(Err(e)) => {
                    tracing::debug!(%relay, error = %e, "relay attempt failed");
                    false
                }
                Err(_) => {
                    tracing::debug!(%relay, "relay attempt timed out");
                    false
                }
            };
            if let Some(known) = lock(&book).relays.get_mut(&relay).filter(|_| reach) {
                if ok { known.succeeded(now()) } else { known.failed(now()) }
            }
            lock(&busy).remove(&relay);
        });
    }
}

/// Whether we reach the internet: a connection to a public address (IP, DNS name or onion). Peers
/// on the LAN don't count; they stay connected when the uplink goes.
fn online(connections: &[crate::ConnectionInfo]) -> bool {
    connections.iter().any(|c| !matches!(c.kind, crate::ConnectionKind::Relayed { .. }) && crate::discovery::reachable(&c.addr))
}

/// Up to `missing` relays to reserve on from `candidates` (ranked), besides the `reserved` ones:
/// those `eligible` and not nearly full, relays sharing a subnet or family with one held or picked
/// before them last.
fn to_reserve<'a>(
    candidates: &'a [(PeerId, KnownRelay)],
    reserved: &HashSet<PeerId>,
    missing: usize,
    eligible: impl Fn(&PeerId, &KnownRelay) -> bool,
) -> Vec<&'a (PeerId, KnownRelay)> {
    let held: BTreeSet<String> = candidates.iter().filter(|(r, _)| reserved.contains(r)).flat_map(|(_, k)| k.groups()).collect();
    let usable: Vec<_> =
        candidates.iter().filter(|(r, k)| !reserved.contains(r) && eligible(r, k) && k.load_now() != Load::Severe).collect();
    crate::discovery::diversify(usable, held, |(_, k)| k.groups()).into_iter().take(missing).collect()
}

/// Relays to use, best first: those not currently failing (nor out of proof-of-work budget for
/// this hour, nor demoted), then the least loaded, then most credit left, then lowest RTT,
/// then most recently reachable.
fn rank(book: &RelayBook, ledger: &crate::metering::Ledger, rtt: &HashMap<PeerId, u64>, us: PeerId) -> Vec<(PeerId, KnownRelay)> {
    let mut ranked: Vec<_> =
        book.relays.iter().filter(|(r, k)| **r != us && !k.addrs.is_empty() && !k.avoided()).map(|(r, k)| (*r, k.clone())).collect();
    ranked.sort_by_key(|(relay, known)| {
        let (behind, credit) = rank_key(relay, known, ledger);
        (behind, known.load_now(), std::cmp::Reverse(credit.unwrap_or(0)), rtt.get(relay).copied().unwrap_or(u64::MAX), std::cmp::Reverse(known.last_reachable))
    });
    ranked
}

/// Up to `n` relays that pipe onion addresses (see `onionrelay`), best first and not nearly full:
/// for each, its first address `dialable` keeps, ending in `/p2p/<relay>`.
#[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))] // browsers only
pub(crate) fn onion_relays(book: &RelayBook, ledger: &crate::metering::Ledger, us: PeerId, n: usize, dialable: impl Fn(&Multiaddr) -> bool) -> Vec<Multiaddr> {
    rank(book, ledger, &HashMap::new(), us)
        .into_iter()
        .filter(|(_, k)| k.limits.as_ref().is_some_and(|l| l.onion.is_some()) && k.load_now() != Load::Severe)
        .filter_map(|(relay, k)| {
            let addr = k.addrs.into_iter().find(|a| dialable(a))?;
            Some(if matches!(addr.iter().last(), Some(Protocol::P2p(_))) { addr } else { addr.with(Protocol::P2p(relay)) })
        })
        .take(n)
        .collect()
}

/// Whether a relay ranks behind the rest (failing, out of proof-of-work budget this hour, or
/// demoted), and the credit we have left with it (`None` if it sells none).
fn rank_key(relay: &PeerId, known: &KnownRelay, ledger: &crate::metering::Ledger) -> (bool, Option<i128>) {
    let credit = known.limits.as_ref().map(|l| ledger.credit_left(relay, &l.terms));
    let broke = ledger.pow_budget_spent(relay, crate::metering::unix_hour());
    (known.failures > 0 || broke || known.standing() == Standing::Demoted, credit)
}

/// Reserves on `relay` ([`try_reserve`]) and scores how it went: accepted is good; failing while
/// we're connected to it is a refusal (a failure to reach it isn't its fault, or not provably).
async fn reserve(node: &Node, relay: PeerId, known: &KnownRelay) -> crate::Result<()> {
    let result = try_reserve(node, relay, known).await;
    let outcome = match &result {
        Ok(()) => Some(Ok(())),
        // It said it was full: refusing is what it warned us of.
        Err(_) if known.load_now() == Load::Severe => None,
        Err(_) if node.status().await?.connections.iter().any(|c| c.peer == relay) => Some(Err(Bad::Refused)),
        Err(_) => None,
    };
    let mut book = lock(&node.relay_book);
    book.went("reserve", &relay, result.is_ok());
    if let Some(outcome) = outcome {
        book.record(&relay, outcome);
    }
    drop(book);
    result
}

/// Reserves on `relay`, trying its addresses in turn. If it refuses and charges, we may owe it:
/// pay with proof-of-work and try once more.
async fn try_reserve(node: &Node, relay: PeerId, known: &KnownRelay) -> crate::Result<()> {
    let try_all = || async {
        let mut last = crate::Error::Reservation("no addresses".into());
        for addr in &known.addrs {
            match crate::rt::timeout(ATTEMPT_TIMEOUT, node.reserve(addr.clone())).await {
                Ok(Ok(_)) => return Ok(()),
                Ok(Err(e)) => last = e,
                Err(_) => last = crate::Error::Reservation(format!("{addr} timed out")),
            }
        }
        Err(last)
    };
    match (try_all().await, &known.limits) {
        (Ok(()), _) => Ok(()),
        (Err(e), Some(limits)) if node.status().await?.connections.iter().any(|c| c.peer == relay) => {
            tracing::info!(%relay, error = %e, "relay refused a reservation; paying with proof-of-work");
            buy(node, relay, limits.terms.free_allowance.min(limits.terms.max_pow_bytes)).await?;
            try_all().await
        }
        (Err(e), _) => Err(e),
    }
}

/// The most a browser buys at once: 2^26 hashes, some seconds of sliced work.
#[cfg(target_arch = "wasm32")]
const BROWSER_MAX_PURCHASE: u64 = 64 * 1024 * 1024;

/// Buys at least `bytes` of credit (1 MiB minimum, so small debts don't mean a challenge per
/// tick) with one challenge: the relay lets one challenge settle all we owe it.
async fn buy(node: &Node, relay: PeerId, bytes: u64) -> crate::Result<()> {
    let bytes = bytes.max(1024 * 1024);
    // Browsers hash on the page's thread (in slices): a big debt is paid over several ticks.
    #[cfg(target_arch = "wasm32")]
    let bytes = bytes.min(BROWSER_MAX_PURCHASE);
    let granted = node.buy_credit(relay, bytes).await?;
    tracing::info!(%relay, granted, "bought relay credit with proof-of-work");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metering::{Ledger, Terms};
    use crate::ConnectionKind;

    #[test]
    fn picks_relays_apart_and_not_full_and_ranks_loaded_ones_later() {
        let at = |a: &str, family: Option<PeerId>| KnownRelay { addrs: vec![a.parse().unwrap()], family, ..KnownRelay::default() };
        let family = PeerId::random();
        let (held, same_net, same_family, apart, full) = (PeerId::random(), PeerId::random(), PeerId::random(), PeerId::random(), PeerId::random());
        let mut severe = at("/ip4/9.9.9.9/tcp/1", None);
        (severe.load, severe.load_at) = (Load::Severe, now());
        let candidates = vec![
            (held, at("/ip4/65.21.1.1/tcp/1", Some(family))),
            (full, severe.clone()),
            (same_net, at("/ip4/65.21.2.2/tcp/1", None)),
            (same_family, at("/ip4/5.6.7.8/tcp/1", Some(family))),
            (apart, at("/ip4/1.2.3.4/tcp/1", None)),
        ];
        let reserved = HashSet::from([held]);
        let picked: Vec<PeerId> = to_reserve(&candidates, &reserved, 1, |_, _| true).into_iter().map(|(r, _)| *r).collect();
        assert_eq!(picked, vec![apart], "not the held one's subnet or family, not the full one");
        let picked: Vec<PeerId> = to_reserve(&candidates, &reserved, 3, |_, _| true).into_iter().map(|(r, _)| *r).collect();
        assert_eq!(picked, vec![apart, same_net, same_family], "clashing ones still do when nothing else will");

        // An old Severe counts as Moderate; loaded relays rank after unloaded ones.
        let mut stale = severe.clone();
        stale.load_at = now() - SEVERE_FOR.as_secs() - 1;
        assert_eq!(stale.load_now(), Load::Moderate);
        let mut book = RelayBook::default();
        book.relays.insert(full, severe);
        book.relays.insert(apart, at("/ip4/1.2.3.4/tcp/1", None));
        let order: Vec<PeerId> = rank(&book, &Ledger::default(), &HashMap::from([(full, 1), (apart, 100)]), PeerId::random()).into_iter().map(|(r, _)| r).collect();
        assert_eq!(order, vec![apart, full], "load before RTT");
    }

    #[test]
    fn decisions_record_how_picks_went_and_how_long_reservations_held() {
        let mut book = RelayBook::default();
        let (a, b) = (PeerId::random(), PeerId::random());
        book.decided(Decision { at: 100, kind: "reserve", candidates: vec![book.ranked(a, None, Some(5))], picks: vec![Pick::new(a, None, 1000), Pick::new(b, None, 0)] });
        book.decided(Decision { at: 100, kind: "stream", candidates: vec![], picks: vec![Pick::new(b, Some(true), 0)] });
        book.went("reserve", &a, true);
        book.went("reserve", &b, false);
        book.went("stream", &a, false); // no stream choice waiting for a: nothing
        let (none, both) = (HashSet::new(), HashSet::from([a, b]));
        book.carried(&HashSet::from([a]), &both, |r| if *r == a { 6000 } else { 500 }, 150);
        let picks = &book.decisions[0].picks;
        assert_eq!((picks[0].held_secs, picks[0].bytes, picks[0].bytes_per_sec), (None, Some(5000), Some(100)), "still held, 5000 bytes in 50 s");
        book.carried(&none, &both, |r| if *r == a { 31_000 } else { 900 }, 400);
        let picks = &book.decisions[0].picks;
        assert_eq!((picks[0].ok, picks[0].held_secs, picks[0].bytes_per_sec), (Some(true), Some(300), Some(100)));
        assert_eq!((picks[1].ok, picks[1].held_secs, picks[1].bytes), (Some(false), None, None), "failed: nothing to measure");
        assert_eq!((book.decisions[1].picks[0].held_secs, book.decisions[1].picks[0].bytes), (None, Some(900)), "the stream's relay is still connected");
        book.carried(&none, &none, |_| 2000, 500);
        assert_eq!(book.decisions[1].picks[0].held_secs, Some(400));
        book.carried(&none, &none, |_| 9999, 600);
        assert_eq!(book.decisions[1].picks[0].bytes, Some(2000), "ended: no longer counted");
        assert_eq!(book.decisions[0].candidates[0].rtt_ms, Some(5));
        for _ in 0..DECISIONS {
            book.decided(Decision { at: 500, kind: "stream", candidates: vec![], picks: vec![] });
        }
        assert_eq!(book.decisions.len(), DECISIONS, "the oldest go");
        assert!(book.decisions.iter().all(|d| d.kind == "stream"));
    }

    #[test]
    fn takes_only_a_few_announced_relays_per_subnet_or_family() {
        let mut book = RelayBook::default();
        let family = PeerId::random();
        for i in 0..PER_GROUP {
            book.relays.insert(PeerId::random(), KnownRelay { addrs: vec![format!("/ip4/65.21.{i}.1/tcp/1").parse().unwrap()], ..KnownRelay::default() });
        }
        let announced = |addr: &str, family: Option<PeerId>| crate::AnnouncedRelay {
            relay: PeerId::random(),
            addrs: vec![addr.parse().unwrap()],
            limits: RelayLimits::default(),
            load: Load::None,
            family,
            seq: now(),
        };
        assert!(book.crowded(&announced("/ip4/65.21.99.1/tcp/1", None)));
        assert!(!book.crowded(&announced("/ip4/1.2.3.4/tcp/1", Some(family))));
        assert!(!book.crowded(&announced("/ip4/127.0.0.1/tcp/1", None)), "no subnet, never crowded");
        // Relays we reached don't count against it.
        for k in book.relays.values_mut() {
            k.last_reachable = now();
        }
        assert!(!book.crowded(&announced("/ip4/65.21.99.1/tcp/1", None)));
    }

    #[test]
    fn ranks_by_credit_then_rtt_and_skips_us() {
        let (rich, fast, slow, us) = (PeerId::random(), PeerId::random(), PeerId::random(), PeerId::random());
        let addr: Multiaddr = "/ip4/1.2.3.4/tcp/1".parse().unwrap();
        let known = |terms: Option<Terms>| KnownRelay {
            addrs: vec![addr.clone()],
            limits: terms.map(|terms| RelayLimits { terms, ..RelayLimits::default() }),
            ..KnownRelay::default()
        };
        let mut book = RelayBook::default();
        book.relays.insert(slow, known(None));
        book.relays.insert(fast, known(None));
        book.relays.insert(rich, known(Some(Terms::default())));
        book.relays.insert(us, known(None));
        book.relays.insert(PeerId::random(), KnownRelay::default()); // no addresses
        let rtt = HashMap::from([(fast, 5), (slow, 50)]);
        let order: Vec<PeerId> = rank(&book, &Ledger::default(), &rtt, us).into_iter().map(|(r, _)| r).collect();
        assert_eq!(order, vec![rich, fast, slow]);
    }

    #[test]
    fn onion_relays_are_those_that_pipe() {
        let (piping, full, plain, far) = (PeerId::random(), PeerId::random(), PeerId::random(), PeerId::random());
        let ws: Multiaddr = "/dns4/relay.example/tcp/443/tls/ws".parse().unwrap();
        let known = |onion: bool, load: Load, addr: &Multiaddr| KnownRelay {
            addrs: vec![addr.clone()],
            limits: Some(RelayLimits { onion: onion.then(crate::OnionRelayLimits::default), ..RelayLimits::default() }),
            load,
            load_at: now(),
            ..KnownRelay::default()
        };
        let mut book = RelayBook::default();
        book.relays.insert(piping, known(true, Load::None, &ws));
        book.relays.insert(full, known(true, Load::Severe, &ws));
        book.relays.insert(plain, known(false, Load::None, &ws));
        book.relays.insert(far, known(true, Load::None, &"/ip4/1.2.3.4/tcp/1".parse().unwrap()));
        let ws_only = |a: &Multiaddr| a.iter().any(|p| matches!(p, Protocol::Tls));
        let got = onion_relays(&book, &Ledger::default(), PeerId::random(), 2, ws_only);
        assert_eq!(got, vec![ws.with(Protocol::P2p(piping))]);
    }

    #[test]
    fn bootstrap_relays_are_never_forgotten() {
        let mut book = RelayBook::default();
        book.add_bootstrap(&BOOTSTRAP_RELAYS[0].parse().unwrap());
        book.relays.insert(PeerId::random(), KnownRelay { addrs: vec!["/ip4/1.2.3.4/tcp/1".parse().unwrap()], ..KnownRelay::default() });
        book.relays.insert(PeerId::random(), KnownRelay { last_seen: now(), ..KnownRelay::default() });
        book.forget_stale();
        assert_eq!(book.relays.len(), 2);
        assert!(book.relays.values().any(|r| r.bootstrap));
        let json = serde_json::to_string(&book).unwrap();
        assert_eq!(serde_json::from_str::<RelayBook>(&json).unwrap().relays.len(), 2);
    }

    #[test]
    fn failing_relays_back_off_rank_last_and_are_given_up() {
        let addr: Multiaddr = "/ip4/1.2.3.4/tcp/1".parse().unwrap();
        let (t, day) = (now(), GIVE_UP_AFTER.as_secs());
        let mut flaky = KnownRelay { addrs: vec![addr.clone()], last_seen: t, ..KnownRelay::default() };
        flaky.failed(t);
        assert!(flaky.backing_off(t + 29) && !flaky.backing_off(t + 30));
        flaky.failed(t + 30);
        assert!(flaky.backing_off(t + 89) && !flaky.backing_off(t + 90));
        for _ in 0..40 {
            flaky.failed(t);
        }
        assert!(flaky.backing_off(t + BACKOFF_MAX.as_secs() - 1) && !flaky.backing_off(t + BACKOFF_MAX.as_secs()));
        // Short of reservations, it's tried again within 5 minutes.
        assert!(!flaky.backing_off_at_most(t + BACKOFF_MAX_SHORT.as_secs(), BACKOFF_MAX_SHORT));

        // Failing, even with credit, ranks after a healthy relay.
        let (failing, healthy) = (PeerId::random(), PeerId::random());
        let mut book = RelayBook::default();
        let terms = Terms::default();
        book.relays.insert(failing, KnownRelay { limits: Some(RelayLimits { terms, ..RelayLimits::default() }), ..flaky.clone() });
        book.relays.insert(healthy, KnownRelay { addrs: vec![addr.clone()], last_seen: t, ..KnownRelay::default() });
        let order: Vec<PeerId> = rank(&book, &Ledger::default(), &HashMap::new(), PeerId::random()).into_iter().map(|(r, _)| r).collect();
        assert_eq!(order, vec![healthy, failing]);

        // Still announced but failing for a day: forgotten, unless it's a bootstrap relay.
        let (gone, kept) = (PeerId::random(), PeerId::random());
        let since_yesterday = KnownRelay { failing_since: t - day, ..flaky.clone() };
        book.relays.insert(gone, since_yesterday.clone());
        book.relays.insert(kept, KnownRelay { bootstrap: true, ..since_yesterday });
        book.forget_stale();
        assert!(!book.relays.contains_key(&gone) && book.relays.contains_key(&kept) && book.relays.contains_key(&failing));

        // Back after two days offline: nobody is given up, and every relay is retried at once.
        let mut book = RelayBook { online_at: t - 2 * day, ..RelayBook::default() };
        book.relays.insert(gone, KnownRelay { failing_since: t - 2 * day, last_seen: t - 2 * day, ..flaky.clone() });
        book.online(t);
        book.forget_stale();
        let back = &book.relays[&gone];
        assert!(back.failures == 0 && !back.backing_off(t) && back.last_seen == t && book.online_at == t);

        // LAN peers alone don't make us online; a public address or an onion does.
        let conn = |addr: &str, kind| crate::ConnectionInfo { peer: PeerId::random(), addr: addr.parse().unwrap(), kind, rtt_ms: None, purposes: vec![] };
        let lan = [conn("/ip4/192.168.1.5/udp/4001/quic-v1", ConnectionKind::Direct), conn("/ip6/fe80::1/tcp/4001", ConnectionKind::Direct)];
        assert!(!online(&lan));
        assert!(online(&[conn("/ip4/65.21.82.174/udp/4001/quic-v1", ConnectionKind::Direct)]));
        assert!(online(&[conn("/onion3/vww6ybal4bd7szmgncyruucpgfkqahzddi37ktceo3ah7ngmcopnpyyd:4001", ConnectionKind::Tor)]));

        // A success clears the record.
        flaky.succeeded(t);
        assert!(flaky.failures == 0 && !flaky.backing_off(t));
    }

    #[test]
    fn debt_is_what_a_relay_carried_for_us_beyond_what_we_paid() {
        let relay = PeerId::random();
        let mut ledger = Ledger::default();
        assert_eq!(ledger.debt(&relay), 0);
        ledger.record_issued(&crate::metering::Receipt { relay, payer: PeerId::random(), epoch: 1, bytes: 80 });
        assert_eq!(ledger.debt(&relay), 80);
        ledger.record_paid(relay, 100);
        assert_eq!(ledger.debt(&relay), 0, "overpaid is credit, not negative debt");
    }

    #[test]
    fn scores_demote_flag_recover_and_blocks_stick() {
        let t = now();
        let mut score = RelayScore::default();
        assert_eq!(score.standing(t), Standing::Good);
        for _ in 0..12 {
            score.record(t, 0.0, Bad::Failed.weight());
        }
        assert_eq!(score.standing(t), Standing::Demoted, "bad, but all within the hour");
        for _ in 0..10 {
            score.record(t, 0.0, Bad::Failed.weight());
        }
        assert_eq!(score.standing(t + FLAG_SPREAD.as_secs()), Standing::Flagged, "spread over an hour: flagged");
        // Evidence fades: after a few half-lives there's too little to hold it against the relay.
        assert_eq!(score.standing(t + 4 * SCORE_HALF_LIFE.as_secs()), Standing::Good);
        // Good events lift it back.
        let mut mixed = score.clone();
        for _ in 0..40 {
            mixed.record(t + FLAG_SPREAD.as_secs(), 1.0, 0.0);
        }
        assert_eq!(mixed.standing(t + FLAG_SPREAD.as_secs()), Standing::Good);
        // A few failures can't demote a new relay; cheating weighs more.
        let mut new = RelayScore::default();
        for _ in 0..4 {
            new.record(t, 0.0, Bad::Cheated.weight());
        }
        assert_eq!(new.standing(t), Standing::Demoted);

        let mut book = RelayBook::default();
        let relay = PeerId::random();
        book.relays.insert(relay, KnownRelay { addrs: vec!["/ip4/1.2.3.4/tcp/1".parse().unwrap()], blocked: true, ..KnownRelay::default() });
        assert!(book.relays[&relay].avoided());
        assert!(rank(&book, &Ledger::default(), &HashMap::new(), PeerId::random()).is_empty(), "blocked relays aren't candidates");
        book.forget_stale();
        assert!(book.relays.contains_key(&relay), "a block is never forgotten");
    }
}
