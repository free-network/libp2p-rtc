//! Automatic relay use: a book of known relays (bootstrap list + announcements), staying in
//! touch with a few of them, holding reservations while we aren't publicly reachable, and buying
//! credit with proof-of-work when it runs low. See PROTOCOL.md, "Node behaviour".

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use crate::rt::{SystemTime, UNIX_EPOCH};

use libp2p::multiaddr::Protocol;
use libp2p::{Multiaddr, PeerId};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::{lock, Event, Node, RelayLimits, Shared, WeakNode};

/// Relays the node starts from: the free-network public relay (freenet-prod-mkg). Its identity is
/// persistent, so the address is stable. Kept in every [`RelayBook`] for good.
#[cfg(not(target_arch = "wasm32"))]
pub const BOOTSTRAP_RELAYS: &[&str] =
    &["/ip4/65.21.82.174/udp/4001/quic-v1/p2p/12D3KooWSmjaPQihdewZJfqxdDP2GMBmgSZrWw3SVwX2yKdy7USt"];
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
}

impl Default for AutoRelay {
    fn default() -> Self {
        Self {
            bootstrap: BOOTSTRAP_RELAYS.iter().map(|a| a.parse().expect("valid bootstrap address")).collect(),
            book: RelayBook::default(),
            reservations: 2,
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
}

impl KnownRelay {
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
            r.bootstrap || (r.last_seen.max(r.last_reachable) >= cutoff && !(r.failures > 0 && r.failing_since <= give_up))
        });
    }
}

impl Node {
    /// The relays this node knows, to persist and pass back in [`AutoRelay::book`] next run.
    /// Empty without [`crate::Config::auto_relay`].
    pub fn relay_book(&self) -> RelayBook {
        lock(&self.relay_book).clone()
    }
}

/// Runs the manager between the event loop and the app: it watches every event, then forwards it.
pub(crate) fn spawn(
    node: WeakNode,
    config: AutoRelay,
    events: mpsc::UnboundedReceiver<Event>,
    app: mpsc::UnboundedSender<Event>,
) {
    {
        let mut book = lock(&node.relay_book);
        *book = config.book;
        for addr in &config.bootstrap {
            book.add_bootstrap(addr);
        }
    }
    let manager = Manager { node, target: config.reservations, busy: Arc::default(), asked: None };
    crate::rt::spawn(manager.run(events, app));
}

struct Manager {
    node: WeakNode,
    target: usize,
    /// Relays with a dial, reservation or purchase in flight.
    busy: Shared<HashSet<PeerId>>,
    /// When we last asked peers for relays.
    asked: Option<crate::rt::Instant>,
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
                let entry = book.relays.entry(announced.relay).or_default();
                entry.addrs.clone_from(&announced.addrs);
                entry.limits = Some(announced.limits.clone());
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
        let candidates = {
            let mut book = lock(&self.node.relay_book);
            // Offline, every relay looks dead: judge them only while we reach the internet.
            if online {
                book.online(now);
                book.forget_stale();
            }
            let ledger = lock(&self.node.ledger);
            rank(&book, &ledger, &rtt, node.peer_id())
        };
        // Reserve first: reserving dials the relay itself, and a dial of ours racing it makes the
        // relay client give up on the reservation.
        if !reachable && reserved.len() < self.target {
            let missing = self.target - reserved.len();
            // Short of reservations: failing relays get another chance sooner.
            let wanted: Vec<_> = candidates
                .iter()
                .filter(|(r, k)| !reserved.contains(r) && self.idle(r) && !k.backing_off_at_most(now, BACKOFF_MAX_SHORT))
                .take(missing)
                .collect();
            // Too few relays we could use: ask our peers for ones we don't know.
            let in_flight = candidates.iter().filter(|(r, _)| !reserved.contains(r) && !self.idle(r)).count();
            if wanted.len() + in_flight < missing && !connected.is_empty() && self.asked.is_none_or(|at| at.elapsed() >= ASK_EVERY) {
                let asked = node.ask_for_relays().await?;
                if asked > 0 {
                    self.asked = Some(crate::rt::Instant::now());
                    tracing::debug!(asked, reserved = reserved.len(), "too few relays to reserve on; asked peers for more");
                }
            }
            for (relay, known) in wanted {
                let known = known.clone();
                self.attempt(node, *relay, true, |node, relay| async move { reserve(&node, relay, &known).await });
            }
        }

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

/// Relays to use, best first: those not currently failing (nor out of proof-of-work budget for
/// this hour), then most credit left, then lowest RTT,
/// then most recently reachable.
fn rank(book: &RelayBook, ledger: &crate::metering::Ledger, rtt: &HashMap<PeerId, u64>, us: PeerId) -> Vec<(PeerId, KnownRelay)> {
    let mut ranked: Vec<_> = book.relays.iter().filter(|(r, k)| **r != us && !k.addrs.is_empty()).map(|(r, k)| (*r, k.clone())).collect();
    ranked.sort_by_key(|(relay, known)| {
        let credit = known.limits.as_ref().map_or(0, |l| ledger.credit_left(relay, &l.terms));
        let broke = ledger.pow_budget_spent(relay, crate::metering::unix_hour());
        (known.failures > 0 || broke, std::cmp::Reverse(credit), rtt.get(relay).copied().unwrap_or(u64::MAX), std::cmp::Reverse(known.last_reachable))
    });
    ranked
}

/// Reserves on `relay`, trying its addresses in turn. If it refuses and charges, we may owe it:
/// pay with proof-of-work and try once more.
async fn reserve(node: &Node, relay: PeerId, known: &KnownRelay) -> crate::Result<()> {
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
}
