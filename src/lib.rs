//! A WebRTC-like peer link on rust-libp2p: direct or relayed connections, hole punching (DCUtR),
//! metered relaying, and message channels. See `DESIGN.md`.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;
use libp2p::core::ConnectedPoint;
use libp2p::multiaddr::Protocol;
use libp2p::swarm::behaviour::toggle::Toggle;
use libp2p::swarm::dial_opts::{DialOpts, PeerCondition};
use libp2p::swarm::{ConnectionId, DialError, NetworkBehaviour, SwarmEvent};
use libp2p::request_response::{self, OutboundRequestId, ProtocolSupport};
use libp2p::{core::transport::ListenerId, gossipsub, identify, kad, noise, ping, relay, yamux, Swarm};
#[cfg(not(target_arch = "wasm32"))]
use libp2p::{autonat, dcutr, mdns, tcp, upnp};
use libp2p::StreamProtocol;
use tokio::sync::{mpsc, oneshot};

mod announce;
pub mod sign;
mod topicrelay;
#[cfg(feature = "nodetrust")]
mod trust;
#[cfg(feature = "nodetrust")]
pub use trust::Nodetrust;
mod platform;
mod rt;
mod autorelay;
mod discovery;
pub use discovery::decode_hint;
pub use wot::{Flag, FlagKind, TrustEdge, TrustGraph, TrustSuggestion};
pub use announce::Load;
pub use autorelay::{AutoRelay, KnownRelay, RelayBook, RelayScore, Standing, BOOTSTRAP_RELAYS};
mod mesh;
mod relaytest;
mod wot;
mod upgrade;
pub mod graph;
pub use mesh::{KnownPeer, PeerBook};
mod channel;
pub use channel::{
    Channel, ChannelFlow, ChannelReader, ChannelState, ChannelWriter, CloseReason, IncomingChannels, IncomingStreams, RawStream,
    RESUME_TIMEOUT, WINDOW, WINDOW_BYTES,
};
pub mod metering;
pub mod onionrelay;
pub use onionrelay::OnionRelayLimits;
pub mod probe;
pub mod replicate;
pub use replicate::{Frame, PublishOptions, Publication, ReplicateFlow, ReplicateLimits, StreamFlow, SubscriberFlow, Subscription, Ticket};
use metering::{Ledger, Receipt, Terms};

#[cfg(not(target_arch = "wasm32"))]
mod tor;
#[cfg(not(target_arch = "wasm32"))]
pub use tor::{OnionConfig, Tor};
/// A stream through Tor ([`Tor::connect`], [`Tor::serve`]).
#[cfg(not(target_arch = "wasm32"))]
pub use arti_client::DataStream as TorStream;

pub use libp2p::identity::Keypair;
pub use libp2p::{Multiaddr, PeerId};

const IDENTIFY_PROTOCOL: &str = "/libp2p-rtc/0.1.0";
const METERING_PROTOCOL: StreamProtocol = StreamProtocol::new("/libp2p-rtc/metering/1");
/// How often we send relays a receipt for what we've sent through them (if anything changed).
const RECEIPT_INTERVAL: Duration = Duration::from_secs(1);
/// Pings in a row a connection may fail (15 s apart, 20 s timeout: about a minute) before we close it.
const DEAD_AFTER_PINGS: u32 = 3;

type DialReply = oneshot::Sender<Result<()>>;
/// How long `Node::start` waits for a listen address another node of ours still holds.
const LISTEN_PATIENCE: Duration = Duration::from_secs(10);
/// Largest message a channel accepts; bigger frames close the channel with an error.
pub const MAX_MESSAGE: usize = 16 * 1024 * 1024;
/// How long dialling waits for a relay to tell us our public address before using its circuit.
const RELAY_WARMUP: Duration = Duration::from_secs(10);
/// After a failed dial, dialling the peer again on the same addresses fails at once for this long,
/// doubling per further failure up to `DIAL_BACKOFF_MAX`: apps retrying a peer that's gone would
/// otherwise cost a relay a circuit request per address each time. New addresses dial at once.
const DIAL_BACKOFF: Duration = Duration::from_secs(5);
const DIAL_BACKOFF_MAX: Duration = Duration::from_secs(5 * 60);

/// A peer we failed to dial: see [`DIAL_BACKOFF`].
/// What the node knows of one peer's connections and dials. An entry lives while there's
/// anything in it (see `PeerState::idle`).
#[derive(Default)]
struct PeerState {
    /// Open connections we still count: one closed for failed pings leaves at once, though
    /// libp2p may take forever to close it (see the ping handler).
    connections: HashMap<ConnectionId, Conn>,
    /// Callers waiting for a connection, each for the dial it made (`None`: one in flight).
    dials: Vec<(Option<ConnectionId>, DialReply)>,
    /// The addresses of those dials.
    dial_addrs: HashSet<Multiaddr>,
    /// The last failed dial: not tried again on the same addresses until `until`.
    failure: Option<DialFailure>,
    /// Hole-punched, its relayed connections still closing: `HolePunched` is emitted once they're
    /// gone, so channels opened after it can't land on a dying connection.
    punched: bool,
    /// Answered identify on a live connection, and callers waiting for that.
    identified: bool,
    identify_waiters: Vec<oneshot::Sender<()>>,
}

struct Conn {
    info: ConnectionInfo,
    /// Pings in a row it failed (see `DEAD_AFTER_PINGS`).
    ping_failures: u32,
}

impl PeerState {
    /// Relayed connections and their relays, closed once DCUtR finds a direct path: libp2p-stream
    /// picks a random connection per stream, so leaving them open would keep sending through the relay.
    fn relayed(&self) -> Vec<(ConnectionId, PeerId)> {
        let relay = |c: &Conn| match c.info.kind {
            ConnectionKind::Relayed { relay } => Some(relay),
            _ => None,
        };
        self.connections.iter().filter_map(|(id, c)| relay(c).map(|r| (*id, r))).collect()
    }

    fn idle(&self, now: rt::Instant) -> bool {
        self.connections.is_empty()
            && self.dials.is_empty()
            && self.identify_waiters.is_empty()
            && self.failure.as_ref().is_none_or(|f| f.until + DIAL_BACKOFF_MAX <= now)
    }
}

struct DialFailure {
    addrs: HashSet<Multiaddr>,
    error: String,
    until: rt::Instant,
    backoff: Duration,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("setting up the transport failed: {0}")]
    Setup(String),
    #[error("listening on {0} failed: {1}")]
    Listen(Multiaddr, String),
    #[error("dialling {0} failed: {1}")]
    Dial(PeerId, String),
    #[error("relay reservation failed: {0}")]
    Reservation(String),
    #[error("opening a channel failed: {0}")]
    OpenChannel(String),
    #[error("the peer doesn't speak {0}")]
    UnsupportedProtocol(String),
    #[error("invalid protocol name {0}")]
    BadProtocol(String),
    #[error("{0} is already accepted by another handle")]
    ProtocolTaken(String),
    #[error("invalid hint: {0}")]
    BadHint(String),
    #[error("no addresses found for {0}")]
    NotFound(PeerId),
    #[error("channel: {0}")]
    Channel(#[from] CloseReason),
    #[error("channel I/O: {0}")]
    Io(#[from] std::io::Error),
    #[error("metering: {0}")]
    Metering(String),
    #[error("replicate: {0}")]
    Replicate(String),
    #[error("invalid ticket: {0}")]
    BadTicket(String),
    #[error("invalid signature domain: {0}")]
    BadDomain(String),
    #[error("invalid topic: {0}")]
    BadTopic(String),
    #[error("publishing failed: {0}")]
    Publish(String),
    #[error("the node has shut down")]
    Shutdown,
}

pub type Result<T> = std::result::Result<T, Error>;

/// Limits a relaying node enforces on circuits it carries for other peers; relays announce them.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RelayLimits {
    pub max_circuit_bytes: u64,
    pub max_circuit_duration: Duration,
    pub max_circuits: usize,
    pub max_circuits_per_peer: usize,
    pub max_reservations: usize,
    /// What peers owe for being relayed: free allowance and proof-of-work price. Reservations and
    /// circuits from peers whose balance is used up are refused until they repay.
    pub terms: Terms,
    /// Replicator streams (see [`replicate`]); `None` doesn't serve them. Relays from before
    /// replication announce none.
    #[serde(default)]
    pub replicate: Option<ReplicateLimits>,
    /// Pipes to onion addresses for peers without Tor (see [`onionrelay`]); `None` doesn't serve
    /// them. Relays from before onion relaying announce none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub onion: Option<OnionRelayLimits>,
}

impl Default for RelayLimits {
    /// Sized for relaying actual traffic, unlike libp2p's hole-punch-only defaults (128 KiB, 2 min).
    fn default() -> Self {
        Self {
            max_circuit_bytes: 256 * 1024 * 1024,
            max_circuit_duration: Duration::from_secs(60 * 60),
            // Two a reservation: a browser can't punch holes, so its circuits stay up, and libp2p
            // counts a peer's circuits both ways (the peers that dialled it use up its own).
            max_circuits: 256,
            max_circuits_per_peer: 16,
            max_reservations: 128,
            terms: Terms::default(),
            replicate: Some(ReplicateLimits::default()),
            onion: Some(OnionRelayLimits::default()),
        }
    }
}

pub struct Config {
    pub keypair: Keypair,
    /// Defaults to all interfaces on random ports, over QUIC and TCP.
    pub listen: Vec<Multiaddr>,
    /// Addresses known to be publicly reachable (e.g. a server's public IP). A relay only serves
    /// reservations once it has a confirmed external address; AutoNAT can also confirm one.
    pub external_addrs: Vec<Multiaddr>,
    /// `Some` makes this node relay for other peers, with these limits; see
    /// `relay_only_when_reachable`. `None` never relays.
    pub relay: Option<RelayLimits>,
    /// The operator's family key, shared by all of its relays: they announce it, signed, and
    /// nodes don't use two relays of one family together (plans/relay-selection.md, §2).
    pub relay_family: Option<Keypair>,
    /// Relay only while a public IPv4 or IPv6 address (or DNS name) of ours is confirmed, e.g. by AutoNAT
    /// or a UPnP port mapping: every peer can reach us then. False relays from the start.
    pub relay_only_when_reachable: bool,
    /// Ask the router for port mappings (UPnP IGD), which make NATed nodes directly reachable.
    pub upnp: bool,
    /// Find and connect to peers on the local network (mDNS).
    pub mdns: bool,
    /// Peers to stay directly connected to, relays included, so the network holds together
    /// without them (see `mesh`). 0 only connects when asked.
    pub mesh_peers: usize,
    /// How often to look for peers reached only over Tor and try to reach them on clearnet
    /// (see `upgrade`); `None` never does. Onion-only nodes never do either way.
    pub tor_upgrade_every: Option<Duration>,
    pub idle_timeout: Duration,
    /// Resolve `/dns*` multiaddrs with the system resolver. Off for IP-only setups without one.
    pub dns: bool,
    /// Name servers to resolve `/dns*` multiaddrs with instead of the system's (Android has no
    /// `/etc/resolv.conf`). Empty: the system's.
    #[cfg(not(target_arch = "wasm32"))]
    pub dns_servers: Vec<std::net::IpAddr>,
    /// Try DCUtR to upgrade relayed connections to direct ones.
    pub hole_punching: bool,
    /// Credit balances from a previous run (see [`Node::ledger`]); persist it to keep them.
    pub ledger: Ledger,
    /// Peers from a previous run (see [`Node::peer_book`]); persist it to find the network again
    /// even when the bootstrap relays are down.
    pub peers: PeerBook,
    /// Peers the node's user trusts to judge relays, and how much (1 to 100; 0 distrusts): see
    /// [`Node::set_trust`] and plans/trust.md.
    pub trust: std::collections::BTreeMap<PeerId, u8>,
    /// `Some` lets the node pick relays, reserve on them while it isn't publicly reachable, and
    /// pay them with proof-of-work, instead of the app calling `reserve` and `buy_credit`.
    pub auto_relay: Option<AutoRelay>,
    /// Once publicly reachable, get a certificate from a nodetrust issuer and serve secure
    /// websockets with it, so browsers can dial us (see [`Nodetrust`]).
    #[cfg(feature = "nodetrust")]
    pub nodetrust: Option<Nodetrust>,
    /// Tor: the node hosts an onion service and dials `/onion3` addresses, as the last resort.
    /// Always on; this only says where Arti keeps its state.
    #[cfg(not(target_arch = "wasm32"))]
    pub onion: OnionConfig,
    /// Privacy mode: Tor only. No clearnet transports, DNS, relaying, hole punching or AutoNAT,
    /// so neither peers nor the directory learn our IP. Build with [`Config::onion_only`].
    #[cfg(not(target_arch = "wasm32"))]
    pub onion_only: bool,
}

impl Config {
    pub fn new(keypair: Keypair) -> Self {
        #[cfg(not(target_arch = "wasm32"))]
        let onion = OnionConfig::in_dir(default_tor_dir(&keypair));
        Self {
            keypair,
            // Browsers can't listen: they're reached through relays.
            listen: if cfg!(target_arch = "wasm32") {
                Vec::new()
            } else {
                vec![
                    "/ip4/0.0.0.0/udp/0/quic-v1".parse().expect("valid multiaddr"),
                    "/ip4/0.0.0.0/tcp/0".parse().expect("valid multiaddr"),
                ]
            },
            external_addrs: Vec::new(),
            relay: (!cfg!(target_arch = "wasm32")).then(RelayLimits::default),
            relay_family: None,
            relay_only_when_reachable: true,
            upnp: !cfg!(target_arch = "wasm32"),
            mdns: !cfg!(target_arch = "wasm32"),
            mesh_peers: mesh::TARGET,
            tor_upgrade_every: (!cfg!(target_arch = "wasm32")).then_some(upgrade::EVERY),
            idle_timeout: Duration::from_secs(60),
            dns: true,
            #[cfg(not(target_arch = "wasm32"))]
            dns_servers: Vec::new(),
            hole_punching: true,
            ledger: Ledger::default(),
            peers: PeerBook::default(),
            trust: Default::default(),
            auto_relay: None,
            #[cfg(feature = "nodetrust")]
            nodetrust: None,
            #[cfg(not(target_arch = "wasm32"))]
            onion,
            #[cfg(not(target_arch = "wasm32"))]
            onion_only: false,
        }
    }

    /// Privacy mode: reachable only as an onion service, dialling only onion addresses.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn onion_only(keypair: Keypair, onion: OnionConfig) -> Self {
        Self {
            listen: Vec::new(),
            dns: false,
            relay: None,
            upnp: false,
            mdns: false,
            onion,
            onion_only: true,
            ..Self::new(keypair)
        }
    }

    /// Settings that would leak our IP address are refused in onion-only mode, not ignored.
    #[cfg(not(target_arch = "wasm32"))]
    fn check_onion_only(&self) -> Result<()> {
        let leaks = [
            (!self.listen.is_empty(), "clearnet listen addresses"),
            (!self.external_addrs.is_empty(), "external addresses"),
            (self.relay.is_some(), "relaying"),
            (self.upnp, "UPnP"),
            (self.mdns, "mDNS"),
            (self.dns, "DNS"),
            #[cfg(feature = "nodetrust")]
            (self.nodetrust.is_some(), "nodetrust (certificates name our IP)"),
        ];
        match leaks.iter().find(|(bad, _)| *bad) {
            Some((_, what)) => Err(Error::Setup(format!("onion-only mode can't be combined with {what}"))),
            None => Ok(()),
        }
    }
}

/// Serializes as `{"type": "connected", "peer": …}` and so on.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum Event {
    /// First connection to `peer`; `addr` is its address as seen from here (`/onion3/…` over Tor).
    Connected { peer: PeerId, relayed: bool, addr: Multiaddr },
    Disconnected { peer: PeerId },
    /// DCUtR replaced a relayed connection with a direct one.
    HolePunched { peer: PeerId },
    HolePunchFailed { peer: PeerId, error: String },
    /// A relay accepted (or renewed) our reservation.
    Reserved { relay: PeerId, renewal: bool },
    /// AutoNAT tested whether `addr` is reachable from outside.
    Reachability { addr: Multiaddr, reachable: bool },
    ExternalAddrConfirmed { addr: Multiaddr },
    /// A relay announced itself on the relay topic for the first time, or changed its addresses
    /// or limits. The announcement is signed by `relay`.
    RelayAnnounced(Box<AnnouncedRelay>),
}

/// A relay learned from the relay topic (see [`Event::RelayAnnounced`], [`Status::relays`]).
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct AnnouncedRelay {
    pub relay: PeerId,
    /// Dialable addresses, each ending in `/p2p/<relay>`: pass one to [`Node::reserve`].
    pub addrs: Vec<Multiaddr>,
    pub limits: RelayLimits,
    /// How full it says it is.
    pub load: Load,
    /// Its operator family's id, if it declared one that checks out.
    pub family: Option<PeerId>,
    /// When it announced this (unix seconds).
    pub seq: u64,
}

#[derive(NetworkBehaviour)]
struct Behaviour {
    // Toggled off in onion-only mode, where they'd reveal or probe our clearnet address.
    relay_client: Toggle<relay::client::Behaviour>,
    relay_server: Toggle<relay::Behaviour>,
    dcutr: Toggle<platform::Dcutr>,
    identify: identify::Behaviour,
    autonat_client: Toggle<platform::AutonatClient>,
    autonat_server: Toggle<platform::AutonatServer>,
    ping: ping::Behaviour,
    stream: libp2p_stream::Behaviour,
    metering: request_response::cbor::Behaviour<metering::Request, metering::Response>,
    /// Peer exchange (see `mesh`).
    pex: request_response::cbor::Behaviour<(), mesh::Peers>,
    pex2: request_response::cbor::Behaviour<(), mesh::SignedPeers>,
    /// Trust edges, for peers that show they trust us (see `wot`).
    trust_exchange: request_response::cbor::Behaviour<serde_bytes::ByteBuf, Vec<serde_bytes::ByteBuf>>,
    /// Relay announcements on request (see `announce::EXCHANGE_PROTOCOL`).
    relay_exchange: request_response::cbor::Behaviour<(), Vec<serde_bytes::ByteBuf>>,
    /// Relay announcements and peer records; every node subscribes and forwards. Also speaks
    /// floodsub, which nodes before gossipsub used.
    gossipsub: gossipsub::Behaviour,
    /// App topics relays carry for peers behind NAT (see `topicrelay`).
    topic_relay: request_response::cbor::Behaviour<topicrelay::Join, topicrelay::Joined>,
    upnp: Toggle<platform::Upnp>,
    mdns: Toggle<platform::Mdns>,
    /// Peer records by peer id (see `discovery`); off in onion-only mode.
    kad: Toggle<kad::Behaviour<kad::store::MemoryStore>>,
}

enum Command {
    /// `always`: also while connected.
    Dial { peer: PeerId, addrs: Vec<Multiaddr>, always: bool, reply: oneshot::Sender<Result<()>> },
    /// Open connections to `peer`.
    Connections { peer: PeerId, reply: oneshot::Sender<Vec<(ConnectionId, ConnectionInfo)>> },
    Reserve { relay_addr: Multiaddr, relay: PeerId, reply: oneshot::Sender<Result<Multiaddr>> },
    /// Listen addresses and confirmed external ones, with `/p2p/<our id>`.
    ListenAddrs { reply: oneshot::Sender<(Vec<Multiaddr>, Vec<Multiaddr>)> },
    Status { reply: oneshot::Sender<(Vec<ConnectionInfo>, Vec<PeerId>, Vec<AnnouncedRelay>)> },
    AddExternalAddr(Multiaddr),
    /// Resolves with the first address the new listener got.
    Listen { addr: Multiaddr, reply: oneshot::Sender<Result<Multiaddr>> },
    /// Our nodetrust `/tls/ws` names: external addresses, announced on nodetrust's topic.
    #[cfg(feature = "nodetrust")]
    SetTrusted(Vec<Multiaddr>),
    /// Resolves once `peer` has answered identify (immediately if it already has).
    WaitIdentified { peer: PeerId, reply: oneshot::Sender<()> },
    Metering { peer: PeerId, request: metering::Request, reply: oneshot::Sender<Result<metering::Response>> },
    Disconnect(PeerId),
    /// Closes one connection (e.g. a Tor one once the peer is reachable on clearnet).
    Close(ConnectionId),
    /// Dials through `via` may be tried again at once (see [`DIAL_BACKOFF`]): we paid it.
    ForgetDialFailures { via: PeerId },
    /// Asks connected peers (not asked lately) for relay announcements; replies how many.
    AskForRelays { reply: oneshot::Sender<usize> },
    /// Asks `peer`, which we trust, for its trust edges.
    FetchTrust { peer: PeerId },
    /// Publishes one of our signed relay flags.
    PublishFlag(Vec<u8>),
    /// Peers we know addresses of and aren't connected to, and our NAT ([`probe`]).
    ProbeTargets { reply: oneshot::Sender<(probe::Targets, probe::Nat)> },
    /// Our signed peer record, as a hint.
    Hint { policy: TorPolicy, reply: oneshot::Sender<String> },
    /// A peer's addresses from the peers topic or the DHT; empty if none were found.
    Resolve { peer: PeerId, reply: oneshot::Sender<Vec<Multiaddr>> },
    /// App topics (see [`Node::topic_subscribe`]).
    TopicSubscribe { topic: String, id: u64, tx: mpsc::Sender<TopicMessage> },
    TopicUnsubscribe { topic: String, id: u64 },
    TopicPublish { topic: String, data: Vec<u8>, reply: oneshot::Sender<Result<()>> },
    /// Stops the swarm; replies once its listeners are closed.
    Shutdown(oneshot::Sender<()>),
}

/// App topics live under this gossipsub prefix, so they never collide with the node's own.
const APP_TOPIC_PREFIX: &str = "/libp2p-rtc/app";
/// Messages an app topic subscription buffers before it drops new ones (gossip is lossy anyway).
const TOPIC_QUEUE: usize = 256;
/// The largest app topic message: gossipsub's limit (64 KiB) less its framing and signature.
pub const MAX_TOPIC_MESSAGE: usize = 60 * 1024;

fn app_topic(topic: &str) -> Result<gossipsub::IdentTopic> {
    if !topic.starts_with('/') || topic.len() > 256 || topic.chars().any(char::is_control) {
        return Err(Error::BadTopic(format!("{topic:?}: must start with / and be at most 256 printable characters")));
    }
    Ok(gossipsub::IdentTopic::new(format!("{APP_TOPIC_PREFIX}{topic}")))
}

/// A message heard on an app topic.
#[derive(Debug, Clone)]
pub struct TopicMessage {
    pub topic: String,
    /// Who published it, as gossipsub reports it. Unsigned (floodsub) messages are accepted, so
    /// this is a claim, not proof: apps that need to know the author sign their payloads.
    pub source: Option<PeerId>,
    pub data: Vec<u8>,
}

/// Messages on one app topic, until dropped (which unsubscribes, once no other subscription
/// on this node holds the topic). See [`Node::topic_subscribe`].
pub struct TopicSubscription {
    topic: String,
    id: u64,
    rx: mpsc::Receiver<TopicMessage>,
    /// Weak: a subscription doesn't keep the node running.
    commands: mpsc::WeakSender<Command>,
}

impl TopicSubscription {
    /// The next message; `None` once the node has shut down.
    pub async fn next(&mut self) -> Option<TopicMessage> {
        self.rx.recv().await
    }

    pub fn topic(&self) -> &str {
        &self.topic
    }
}

impl Drop for TopicSubscription {
    fn drop(&mut self) {
        if let Some(commands) = self.commands.upgrade() {
            let _ = commands.try_send(Command::TopicUnsubscribe { topic: self.topic.clone(), id: self.id });
        }
    }
}

type Shared<T> = Arc<Mutex<T>>;

fn lock<T>(shared: &Shared<T>) -> std::sync::MutexGuard<'_, T> {
    shared.lock().expect("metering state lock poisoned")
}

/// Channel traffic: per peer for [`Node::status`], and per relay for receipts (bytes we sent
/// through each relay while their peer was reachable only through it; payers pay for what they
/// send, so each relayed byte is charged once).
#[derive(Default)]
struct Meter {
    route: HashMap<PeerId, PeerId>,
    sent: HashMap<PeerId, u64>,
    receipted: HashMap<PeerId, u64>,
    traffic: HashMap<PeerId, Traffic>,
    /// Bytes each relay's circuits carried for us, both ways (`sent` counts ours only, for receipts).
    carried: HashMap<PeerId, u64>,
    /// Our relayed connections and their relays, to count a stream's bytes for the relay that
    /// carries its connection, even when the peer is also reachable directly.
    relayed: HashMap<ConnectionId, PeerId>,
}

impl Meter {
    /// `bytes` sent to `peer`, on `connection` if known.
    fn record(&mut self, peer: PeerId, connection: Option<ConnectionId>, bytes: usize) {
        self.traffic.entry(peer).or_default().sent += bytes as u64;
        if let Some(relay) = self.route.get(&peer) {
            *self.sent.entry(*relay).or_default() += bytes as u64;
        }
        self.count_carried(peer, connection, bytes);
    }

    fn record_received(&mut self, peer: PeerId, connection: Option<ConnectionId>, bytes: usize) {
        self.traffic.entry(peer).or_default().received += bytes as u64;
        self.count_carried(peer, connection, bytes);
    }

    /// Counts `bytes` for the relay of `connection`, or without one known, the relay `peer` is
    /// reachable through only.
    fn count_carried(&mut self, peer: PeerId, connection: Option<ConnectionId>, bytes: usize) {
        let via = connection.and_then(|c| self.relayed.get(&c)).or_else(|| self.route.get(&peer)).copied();
        if let Some(relay) = via {
            *self.carried.entry(relay).or_default() += bytes as u64;
        }
    }

    /// Every byte `relay` has carried for us since we started: through its circuits, and on
    /// streams with it (replicator uploads and subscriptions), both ways.
    pub(crate) fn through(&self, relay: &PeerId) -> u64 {
        let own = self.traffic.get(relay).map_or(0, |t| t.sent + t.received);
        self.carried.get(relay).copied().unwrap_or(0) + own
    }
}

/// Bytes sent and received on channels with one peer (message frames; transport overhead excluded).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct Traffic {
    pub sent: u64,
    pub received: u64,
}

/// How one open connection reaches its peer.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum ConnectionKind {
    Direct,
    Relayed { relay: PeerId },
    Tor,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ConnectionInfo {
    pub peer: PeerId,
    /// The peer's address as seen from here.
    pub addr: Multiaddr,
    pub kind: ConnectionKind,
    /// Round-trip time from the latest ping, in milliseconds.
    pub rtt_ms: Option<u64>,
    /// What the connection is for, sorted: `relay` (we're reserved on it or reach peers through
    /// it), `relaying` (we relay for it), `mesh`, `dht`, the protocols of open channels and
    /// whatever apps tagged the peer with ([`Node::tag`]). The same for every connection to a peer.
    pub purposes: Vec<String>,
}

/// Purposes apps hold on peers ([`Node::tag`]), counted: two channels on one protocol hold it twice.
pub(crate) type Tags = HashMap<PeerId, HashMap<String, usize>>;

/// Holds a purpose on a peer (see [`Node::tag`]) until dropped.
pub struct Tag {
    tags: Shared<Tags>,
    peer: PeerId,
    purpose: String,
}

impl Drop for Tag {
    fn drop(&mut self) {
        let mut tags = lock(&self.tags);
        if let Some(purposes) = tags.get_mut(&self.peer) {
            if let Some(n) = purposes.get_mut(&self.purpose) {
                *n -= 1;
                if *n == 0 {
                    purposes.remove(&self.purpose);
                }
            }
            if purposes.is_empty() {
                tags.remove(&self.peer);
            }
        }
    }
}

/// What [`Node::flow`] returns.
#[derive(Debug, Clone, serde::Serialize)]
pub struct Flow {
    pub channels: Vec<ChannelFlow>,
    /// When we may serve replicator streams (relays, see [`Config::relay`]).
    pub replicate: Option<replicate::ReplicateFlow>,
}

/// A snapshot of the node, e.g. for drawing its connections.
#[derive(Debug, Clone, serde::Serialize)]
pub struct Status {
    pub peer_id: PeerId,
    /// Every open connection (a peer can have several, e.g. relayed and direct while hole punching).
    pub connections: Vec<ConnectionInfo>,
    /// Relays we hold a reservation on.
    pub reservations: Vec<PeerId>,
    /// Channel traffic per peer since the node started.
    pub traffic: HashMap<PeerId, Traffic>,
    /// Relays announced on the relay topic within the last few minutes.
    pub relays: Vec<AnnouncedRelay>,
    /// Whether we relay for other peers right now (see [`Config::relay_only_when_reachable`]).
    pub relaying: bool,
}

/// Whether a channel may run over Tor, for one channel ([`Node::open_channel_with`]) or a
/// protocol's inbound channels ([`Node::accept_with`]). Either way, this is about the path, not
/// anonymity: on a clearnet node, peers still learn our addresses (from identify and our hint).
/// Anonymity is [`Config::onion_only`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TorPolicy {
    /// Clearnet first, Tor as the last resort.
    #[default]
    Auto,
    /// Never over Tor.
    Never,
    /// Only over Tor.
    Only,
}

impl TorPolicy {
    /// Whether a connection (over Tor or not) may carry the channel.
    pub fn allows(self, over_tor: bool) -> bool {
        match self {
            TorPolicy::Auto => true,
            TorPolicy::Never => !over_tor,
            TorPolicy::Only => over_tor,
        }
    }
}

/// Handle to a running node. Cheap to clone; the node shuts down when every handle is dropped.
#[derive(Clone)]
pub struct Node {
    peer_id: PeerId,
    /// For app signatures ([`Node::sign`]).
    keypair: Keypair,
    commands: mpsc::Sender<Command>,
    streams: libp2p_stream::Control,
    ledger: Shared<Ledger>,
    meter: Shared<Meter>,
    protocols: Shared<channel::Protocols>,
    resumable: Shared<channel::Resumable>,
    relay_book: Shared<RelayBook>,
    relaying: Arc<AtomicBool>,
    peer_book: Shared<PeerBook>,
    tags: Shared<Tags>,
    wot: Shared<wot::Wot>,
    /// Relays we're paying with proof-of-work right now: one payment per relay at a time, however
    /// many of our streams it carries.
    payments: Shared<HashSet<PeerId>>,
    /// The replicator streams we serve, once we do (`replicate::serve`).
    replicate_hub: Shared<Option<replicate::HubRef>>,
}

/// A [`Node`] that doesn't keep the node running, for background tasks.
#[derive(Clone)]
struct WeakNode {
    peer_id: PeerId,
    keypair: Keypair,
    commands: mpsc::WeakSender<Command>,
    streams: libp2p_stream::Control,
    ledger: Shared<Ledger>,
    meter: Shared<Meter>,
    protocols: Shared<channel::Protocols>,
    resumable: Shared<channel::Resumable>,
    relay_book: Shared<RelayBook>,
    relaying: Arc<AtomicBool>,
    peer_book: Shared<PeerBook>,
    tags: Shared<Tags>,
    wot: Shared<wot::Wot>,
    payments: Shared<HashSet<PeerId>>,
    /// The replicator streams we serve, once we do (`replicate::serve`).
    replicate_hub: Shared<Option<replicate::HubRef>>,
}

impl WeakNode {
    fn upgrade(&self) -> Option<Node> {
        Some(Node {
            peer_id: self.peer_id,
            keypair: self.keypair.clone(),
            commands: self.commands.upgrade()?,
            streams: self.streams.clone(),
            ledger: self.ledger.clone(),
            meter: self.meter.clone(),
            protocols: self.protocols.clone(),
            resumable: self.resumable.clone(),
            relay_book: self.relay_book.clone(),
            relaying: self.relaying.clone(),
            peer_book: self.peer_book.clone(),
            tags: self.tags.clone(),
            wot: self.wot.clone(),
            payments: self.payments.clone(),
            replicate_hub: self.replicate_hub.clone(),
        })
    }
}

impl Node {
    /// Starts the node and returns once it's listening on every `config.listen` address.
    pub async fn start(config: Config) -> Result<(Node, mpsc::UnboundedReceiver<Event>)> {
        #[cfg(not(target_arch = "wasm32"))]
        ensure_crypto_provider();
        #[cfg(not(target_arch = "wasm32"))]
        let onion_only = config.onion_only;
        #[cfg(target_arch = "wasm32")]
        let onion_only = false;
        let permits = platform::CircuitPermits::default();
        let ledger: Shared<Ledger> = Arc::new(Mutex::new(config.ledger.clone()));
        let relaying = Arc::new(AtomicBool::new(config.relay.is_some() && !config.relay_only_when_reachable));
        #[allow(unused_mut)]
        let mut listen = config.listen.clone();
        #[cfg(not(target_arch = "wasm32"))]
        let tor = {
            if config.onion_only {
                config.check_onion_only()?;
            }
            let tor = tor::TorTransport::start(&config.onion).await.map_err(|e| Error::Setup(format!("Tor: {e}")))?;
            if !tor.offline() {
                listen.push(tor::listen_addr(config.onion.port));
            }
            tor
        };
        #[cfg(not(target_arch = "wasm32"))]
        let tor_client = tor.client();
        #[cfg(feature = "nodetrust")]
        let cert = config.nodetrust.as_ref().map(|_| nodetrust::wss::CertHandle::default());
        #[cfg(not(target_arch = "wasm32"))]
        let extra = Extra {
            plain_websocket: false,
            #[cfg(not(target_arch = "wasm32"))]
            tor: Some(tor),
            #[cfg(feature = "nodetrust")]
            cert: cert.clone(),
        };
        let pipes = onionrelay::Dialer::new(ledger.clone());
        #[cfg(not(target_arch = "wasm32"))]
        let mut swarm = build_swarm(&config, &ledger, &relaying, extra, permits.clone(), pipes.clone()).await?;
        #[cfg(target_arch = "wasm32")]
        let mut swarm = build_swarm(&config, &ledger, &relaying, permits.clone(), pipes.clone())?;
        let peer_id = *swarm.local_peer_id();

        let mut pending: HashMap<ListenerId, Multiaddr> = HashMap::new();
        // A node started again in the same process (rtc-node applying new settings) finds its
        // ports still taken: the old node's QUIC endpoint holds its socket while connections drain.
        let patience = crate::rt::Instant::now() + LISTEN_PATIENCE;
        for addr in listen {
            let id = loop {
                match swarm.listen_on(addr.clone()) {
                    Ok(id) => break id,
                    // ponytail: matched on Debug, the io::Error is buried in transport wrappers.
                    Err(e) if format!("{e:?}").contains("AddrInUse") && crate::rt::Instant::now() < patience => {
                        crate::rt::sleep(Duration::from_millis(200)).await;
                    }
                    Err(e) => return Err(Error::Listen(addr.clone(), format!("{e:?}"))),
                }
            };
            pending.insert(id, addr);
        }
        while !pending.is_empty() {
            match swarm.select_next_some().await {
                SwarmEvent::NewListenAddr { listener_id, .. } => {
                    pending.remove(&listener_id);
                }
                SwarmEvent::ListenerClosed { listener_id, reason, .. } => {
                    if let Some(addr) = pending.remove(&listener_id) {
                        return Err(Error::Listen(addr, format!("{reason:?}")));
                    }
                }
                _ => {}
            }
        }
        let external_addrs = config.external_addrs;
        for addr in external_addrs.iter().cloned() {
            swarm.add_external_address(addr);
        }

        let streams = swarm.behaviour().stream.new_control();
        pipes.start(streams.clone());
        let (commands, command_rx) = mpsc::channel(32);
        let (events, event_rx) = mpsc::unbounded_channel();
        let meter: Shared<Meter> = Arc::default();
        let metering = Metering {
            keypair: config.keypair.clone(),
            terms: config.relay.as_ref().map(|r| r.terms.clone()),
            relaying: relaying.clone(),
            ledger: ledger.clone(),
            meter: meter.clone(),
            epoch: random_u64(),
            requests: HashMap::new(),
        };
        let resumable: Shared<channel::Resumable> = Arc::default();
        let closed = lock(&resumable).closed.clone();
        let relay = config.relay.clone().map(|limits| (limits, config.relay_only_when_reachable));
        let peer_book: Shared<PeerBook> = Arc::new(Mutex::new(config.peers));
        let wot: Shared<wot::Wot> = Arc::new(Mutex::new(wot::Wot::new(config.keypair.clone(), config.trust.clone())));
        let mut event_loop = EventLoop::new(swarm, command_rx, events, metering, relay, closed);
        (event_loop.peer_book, event_loop.mesh_peers) = (peer_book.clone(), config.mesh_peers);
        event_loop.wot = wot.clone();
        event_loop.relay_family = config.relay_family.clone();
        let replicate_fill = event_loop.relay_load.replicate.clone();
        #[cfg(not(target_arch = "wasm32"))]
        let onion_fill = event_loop.relay_load.onion.clone();
        event_loop.circuit_permits = permits;
        let (topic_pay, topic_pay_rx) = mpsc::unbounded_channel();
        event_loop.topic_pay = Some(topic_pay);
        event_loop.update_relaying();
        rt::spawn(event_loop.run());
        let node = Node {
            peer_id,
            keypair: config.keypair.clone(),
            commands,
            streams,
            ledger,
            meter,
            protocols: Arc::default(),
            resumable,
            relay_book: Arc::default(),
            relaying,
            peer_book,
            tags: Arc::default(),
            wot,
            payments: Arc::default(),
            replicate_hub: Arc::default(),
        };
        rt::spawn(fetch_trust(node.downgrade()));
        rt::spawn(pay_for_topics(node.downgrade(), topic_pay_rx));
        #[cfg(feature = "nodetrust")]
        if let (Some(nodetrust), Some(cert)) = (config.nodetrust, cert) {
            trust::spawn(node.downgrade(), config.keypair.clone(), nodetrust, cert);
        }
        let relay_tests = relaytest::Pending::default();
        let event_rx = match config.auto_relay {
            Some(auto_relay) => {
                let (app, app_rx) = mpsc::unbounded_channel();
                autorelay::spawn(node.downgrade(), auto_relay, event_rx, app, relay_tests.clone());
                app_rx
            }
            None => event_rx,
        };
        // An onion-only node's timing would give it away, and it has no clearnet to move to.
        let replicate = config.relay.as_ref().filter(|_| !onion_only).and_then(|l| Some((l.replicate.clone()?, l.terms.clone())));
        if let Some((limits, terms)) = replicate {
            replicate::serve(&node, limits, terms, replicate_fill)?;
        }
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(l) = config.relay.as_ref().filter(|_| !onion_only)
            && let Some(limits) = l.onion.clone()
        {
            let relay = onionrelay::Relay {
                limits,
                max_bytes: l.max_circuit_bytes,
                max_duration: l.max_circuit_duration,
                terms: l.terms.clone(),
                tor: tor_client,
                pipe_to: config.onion.pipe_to,
                fill: onion_fill,
            };
            onionrelay::serve(&node, relay)?;
        }
        if !onion_only {
            probe::serve(&node)?;
            relaytest::serve(&node, relay_tests)?;
            if let Some(every) = config.tor_upgrade_every {
                upgrade::spawn(node.downgrade(), every);
            }
        }
        Ok((node, event_rx))
    }

    fn downgrade(&self) -> WeakNode {
        WeakNode {
            peer_id: self.peer_id,
            keypair: self.keypair.clone(),
            commands: self.commands.downgrade(),
            streams: self.streams.clone(),
            ledger: self.ledger.clone(),
            meter: self.meter.clone(),
            protocols: self.protocols.clone(),
            resumable: self.resumable.clone(),
            relay_book: self.relay_book.clone(),
            relaying: self.relaying.clone(),
            peer_book: self.peer_book.clone(),
            tags: self.tags.clone(),
            wot: self.wot.clone(),
            payments: self.payments.clone(),
            replicate_hub: self.replicate_hub.clone(),
        }
    }

    pub fn peer_id(&self) -> PeerId {
        self.peer_id
    }

    /// Signs `data` for an app under `domain` (starting with `/`) with our identity key; anyone
    /// checks it against our `PeerId` with [`sign::verify`]. See [`sign::message`] for what is
    /// signed: never something the node itself signs, whatever the app passes.
    pub fn sign(&self, domain: &str, data: &[u8]) -> Result<Vec<u8>> {
        sign::sign(&self.keypair, domain, data)
    }

    /// Addresses this node listens on (with `/p2p/<id>` appended), for publishing to peers.
    /// Starts listening on `addr`; resolves with the address the listener got (e.g. its port).
    pub async fn listen(&self, addr: Multiaddr) -> Result<Multiaddr> {
        let (reply, rx) = oneshot::channel();
        self.command(Command::Listen { addr, reply }).await?;
        rx.await.map_err(|_| Error::Shutdown)?
    }

    /// Listen addresses, and confirmed external ones.
    pub(crate) async fn listen_and_external_addrs(&self) -> Result<(Vec<Multiaddr>, Vec<Multiaddr>)> {
        let (reply, rx) = oneshot::channel();
        self.command(Command::ListenAddrs { reply }).await?;
        rx.await.map_err(|_| Error::Shutdown)
    }

    #[cfg(feature = "nodetrust")]
    pub(crate) async fn set_trusted_addrs(&self, addrs: Vec<Multiaddr>) -> Result<()> {
        self.command(Command::SetTrusted(addrs)).await
    }

    pub async fn listen_addrs(&self) -> Result<Vec<Multiaddr>> {
        let (reply, rx) = oneshot::channel();
        self.command(Command::ListenAddrs { reply }).await?;
        Ok(rx.await.map_err(|_| Error::Shutdown)?.0)
    }

    /// Everything to publish so peers can dial us: listen addresses (relay circuits and onion
    /// included) and confirmed external addresses, each ending in `/p2p/<our id>`.
    pub async fn addresses(&self) -> Result<Vec<Multiaddr>> {
        let (reply, rx) = oneshot::channel();
        self.command(Command::ListenAddrs { reply }).await?;
        let (mut addrs, external) = rx.await.map_err(|_| Error::Shutdown)?;
        for addr in external {
            if !addrs.contains(&addr) {
                addrs.push(addr);
            }
        }
        Ok(addrs)
    }

    /// Declares `addr` publicly reachable, e.g. after the app learned it from a port mapping.
    /// Relays need one before they serve reservations.
    pub async fn add_external_addr(&self, addr: Multiaddr) -> Result<()> {
        self.command(Command::AddExternalAddr(addr)).await
    }

    /// Connects to `peer` over any of `addrs` (direct or `/p2p-circuit`). Resolves once connected;
    /// succeeds immediately if a connection already exists.
    /// Onion addresses are tried only after every other address failed: Tor is the slow last resort.
    /// The addresses are remembered, to redial `peer` when a channel to it breaks.
    pub async fn dial(&self, peer: PeerId, addrs: Vec<Multiaddr>) -> Result<()> {
        self.dial_with(peer, addrs, TorPolicy::Auto).await
    }

    /// [`Node::dial`], only on the addresses `policy` allows. Unless it's [`TorPolicy::Auto`],
    /// succeeds only once there is a connection it allows: a connection over the other kind of
    /// path doesn't count, and a new one is dialled next to it.
    pub async fn dial_with(&self, peer: PeerId, addrs: Vec<Multiaddr>, policy: TorPolicy) -> Result<()> {
        if policy != TorPolicy::Auto {
            if self.connection_for(peer, policy).await?.is_some() {
                return Ok(());
            }
            let addrs: Vec<Multiaddr> = addrs.into_iter().filter(|a| policy.allows(is_onion(a))).collect();
            if addrs.is_empty() {
                return Err(Error::Dial(peer, format!("no address allowed by tor policy {policy:?}")));
            }
            self.remember(peer, &addrs);
            self.dial_once(peer, addrs, true).await?;
            return match self.connection_for(peer, policy).await? {
                Some(_) => Ok(()),
                None => Err(Error::Dial(peer, format!("connected, but not as tor policy {policy:?} allows"))),
            };
        }
        self.remember(peer, &addrs);
        // Connected already (e.g. a channel resuming after hole punching replaced the relayed
        // connection): nothing to dial, and no relays to warm up, which can take 10 s each.
        if self.connection_for(peer, policy).await?.is_some() {
            return Ok(());
        }
        let (onion, clear): (Vec<_>, Vec<_>) = addrs.into_iter().partition(is_onion);
        if clear.is_empty() {
            return self.dial_once(peer, onion, false).await;
        }
        match self.dial_once(peer, clear, false).await {
            Err(e) if !onion.is_empty() => {
                tracing::debug!(%peer, error = %e, "clearnet dial failed, trying Tor");
                self.dial_once(peer, onion, false).await
            }
            result => result,
        }
    }

    /// Remembers `addrs` to redial `peer` when a channel to it breaks.
    fn remember(&self, peer: PeerId, addrs: &[Multiaddr]) {
        let mut resumable = lock(&self.resumable);
        let known = resumable.addrs.entry(peer).or_default();
        known.extend(addrs.iter().filter(|a| !known.contains(a)).cloned().collect::<Vec<_>>());
    }

    /// An open connection to `peer` that `policy` allows, preferring direct ones.
    pub(crate) async fn connection_for(&self, peer: PeerId, policy: TorPolicy) -> Result<Option<ConnectionId>> {
        let (reply, rx) = oneshot::channel();
        self.command(Command::Connections { peer, reply }).await?;
        let mut connections = rx.await.map_err(|_| Error::Shutdown)?;
        connections.sort_by_key(|(_, info)| !matches!(info.kind, ConnectionKind::Direct));
        Ok(connections.into_iter().find(|(_, info)| policy.allows(is_onion(&info.addr))).map(|(id, _)| id))
    }

    /// Whether `connection` (to anyone) runs over Tor; `None` once it's closed.
    pub(crate) async fn over_tor(&self, peer: PeerId, connection: ConnectionId) -> Result<Option<bool>> {
        let (reply, rx) = oneshot::channel();
        self.command(Command::Connections { peer, reply }).await?;
        let connections = rx.await.map_err(|_| Error::Shutdown)?;
        Ok(connections.into_iter().find(|(id, _)| *id == connection).map(|(_, info)| is_onion(&info.addr)))
    }

    /// `always`: dial even while connected (a connection of the wrong kind for a tor policy).
    async fn dial_once(&self, peer: PeerId, addrs: Vec<Multiaddr>, always: bool) -> Result<()> {
        #[cfg(target_arch = "wasm32")]
        let addrs = self.through_onion_relays(addrs);
        // Connect to each relay first and wait for identify: it tells us our public address, which
        // DCUtR offers the other side. Dialling the circuit cold races that and the punch fails.
        let relays: HashMap<PeerId, Multiaddr> = addrs.iter().filter_map(relay_of).collect();
        for (relay, relay_addr) in relays {
            let warm = async {
                self.dial_direct(relay, vec![relay_addr]).await?;
                let (reply, rx) = oneshot::channel();
                self.command(Command::WaitIdentified { peer: relay, reply }).await?;
                rx.await.map_err(|_| Error::Shutdown)
            };
            match rt::timeout(RELAY_WARMUP, warm).await {
                Ok(Ok(())) => {}
                // The circuit dial below reports the real failure; hole punching just gets less likely.
                Ok(Err(e)) => tracing::warn!(%relay, error = %e, "couldn't reach relay before dialling through it"),
                Err(_) => tracing::warn!(%relay, "relay didn't answer identify in time; hole punching may fail"),
            }
        }
        // libp2p tries 8 addresses at a time, in order: circuits first, so a peer with many
        // unreachable addresses is still reached at once (DCUtR then goes direct).
        let mut addrs = addrs;
        addrs.sort_by_key(discovery::rank);
        self.dial_peer(peer, addrs, always).await
    }

    /// Browsers have no Tor: onion addresses go through up to 2 relays that pipe them (see
    /// [`onionrelay`]), and are dropped when we know none.
    #[cfg(target_arch = "wasm32")]
    fn through_onion_relays(&self, addrs: Vec<Multiaddr>) -> Vec<Multiaddr> {
        let bare_onion = |a: &Multiaddr| matches!(a.iter().next(), Some(Protocol::Onion3(_)));
        if !addrs.iter().any(bare_onion) {
            return addrs;
        }
        let relays = {
            let book = lock(&self.relay_book);
            let ledger = lock(&self.ledger);
            let loopback = platform::page_on_loopback();
            autorelay::onion_relays(&book, &ledger, self.peer_id, 2, |a| platform::browser_dialable(a, loopback))
        };
        if relays.is_empty() {
            tracing::debug!("no relay pipes onion addresses: can't dial them");
        }
        let mut piped = onionrelay::through(&addrs, &relays);
        piped.extend(addrs.into_iter().filter(|a| !bare_onion(a)));
        piped
    }

    async fn dial_direct(&self, peer: PeerId, addrs: Vec<Multiaddr>) -> Result<()> {
        self.dial_peer(peer, addrs, false).await
    }

    async fn dial_peer(&self, peer: PeerId, addrs: Vec<Multiaddr>, always: bool) -> Result<()> {
        let (reply, rx) = oneshot::channel();
        self.command(Command::Dial { peer, addrs, always, reply }).await?;
        rx.await.map_err(|_| Error::Shutdown)?
    }

    /// Reserves a slot on the relay at `relay_addr` (must end in `/p2p/<relay id>`) and returns the
    /// circuit address other peers can dial us on. libp2p renews the reservation automatically.
    pub async fn reserve(&self, relay_addr: Multiaddr) -> Result<Multiaddr> {
        let Some(Protocol::P2p(relay)) = relay_addr.iter().last() else {
            return Err(Error::Reservation(format!("{relay_addr} doesn't end in /p2p/<relay id>")));
        };
        let (reply, rx) = oneshot::channel();
        self.command(Command::Reserve { relay_addr, relay, reply }).await?;
        rx.await.map_err(|_| Error::Shutdown)?
    }

    /// Subscribes to an app topic (any name starting with `/`, e.g. `/myapp/search/1`): messages
    /// peers publish on it, flooded over the gossipsub mesh. Only nodes subscribed to a topic
    /// forward it, so its subscribers need connections to each other (open a channel to keep one).
    pub async fn topic_subscribe(&self, topic: &str) -> Result<TopicSubscription> {
        app_topic(topic)?;
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel(TOPIC_QUEUE);
        self.command(Command::TopicSubscribe { topic: topic.to_owned(), id, tx }).await?;
        Ok(TopicSubscription { topic: topic.to_owned(), id, rx, commands: self.commands.downgrade() })
    }

    /// Publishes `data` (at most [`MAX_TOPIC_MESSAGE`] bytes) on an app topic; we needn't be
    /// subscribed. With no subscribed peer around, nobody hears it, and that is not an error.
    pub async fn topic_publish(&self, topic: &str, data: Vec<u8>) -> Result<()> {
        app_topic(topic)?;
        if data.len() > MAX_TOPIC_MESSAGE {
            return Err(Error::Publish(format!("{} bytes is over the limit of {MAX_TOPIC_MESSAGE}", data.len())));
        }
        let (reply, rx) = oneshot::channel();
        self.command(Command::TopicPublish { topic: topic.to_owned(), data, reply }).await?;
        rx.await.map_err(|_| Error::Shutdown)?
    }

    /// Stops the node now, even while other handles or channels hold it: every channel's peer
    /// is told (see [`CloseReason::PeerShutdown`]), every connection and listener closes, and
    /// later calls fail with [`Error::Shutdown`]. Resolves once the ports are free.
    pub async fn shutdown(&self) {
        if lock(&self.resumable).going_away.borrow().is_none() {
            self.say_goodbye(false).await;
        }
        let (reply, rx) = oneshot::channel();
        if self.command(Command::Shutdown(reply)).await.is_ok() {
            let _ = rx.await;
        }
    }

    /// Asks connected peers (each at most every 10 minutes) for the relays they've heard
    /// announced; those that answer show up as [`Event::RelayAnnounced`]. Returns how many it asked.
    pub(crate) async fn ask_for_relays(&self) -> Result<usize> {
        let (reply, rx) = oneshot::channel();
        self.command(Command::AskForRelays { reply }).await?;
        rx.await.map_err(|_| Error::Shutdown)
    }

    /// The web of trust as far as we see it: whom our user trusts, the edges the peers we trust
    /// gave us, and how much each peer within 2 hops counts (plans/trust.md, layer 2).
    pub fn trust(&self) -> TrustGraph {
        lock(&self.wot).graph()
    }

    /// Peers the user might want to trust, with why: those the peers it trusts trust, and those
    /// apps exchanged real traffic with on channels. Suggestions only: nothing is trusted until
    /// the user does so ([`Node::set_trust`]); show them to the user, never act on them in an app.
    pub fn trust_suggestions(&self) -> Vec<wot::TrustSuggestion> {
        let traffic: HashMap<PeerId, u64> = lock(&self.meter).traffic.iter().map(|(p, t)| (*p, t.sent + t.received)).collect();
        let last_seen: HashMap<PeerId, u64> = lock(&self.peer_book).peers.iter().map(|(p, k)| (*p, k.last_seen)).collect();
        let relays: HashSet<PeerId> = lock(&self.relay_book).relays.keys().copied().collect();
        let graph = lock(&self.wot).graph();
        wot::suggestions(&graph, self.peer_id, &traffic, &last_seen, &relays)
    }

    /// Trusts `peer` to judge relays with `weight` (1 to 100), distrusts it (0: it counts for
    /// nothing, even when peers we trust trust it; kept local) or forgets it (`None`). This is
    /// the user's decision, not an app's. Fetches its edges soon after.
    pub fn set_trust(&self, peer: PeerId, weight: Option<u8>) {
        lock(&self.wot).set(peer, weight);
        if weight.unwrap_or(0) > 0 {
            let node = self.downgrade();
            rt::spawn(async move {
                if let Some(node) = node.upgrade() {
                    fetch_trust_from(&node, peer).await;
                }
            });
        }
    }

    /// The flags standing against `relay` that count for us, with each flagger's weight
    /// (plans/trust.md, layer 3).
    pub fn flags_against(&self, relay: &PeerId) -> Vec<(Flag, f64)> {
        lock(&self.wot).flags_against(relay)
    }

    /// Closes every connection to `peer`.
    pub async fn disconnect(&self, peer: PeerId) -> Result<()> {
        self.command(Command::Disconnect(peer)).await
    }

    /// Our credit balance with `peer`: positive if it has given us more than we gave it.
    pub fn balance(&self, peer: &PeerId) -> i128 {
        lock(&self.ledger).balance(peer)
    }

    /// A copy of the ledger, to persist and pass back in [`Config::ledger`] next run.
    /// Open connections, relay reservations and channel traffic.
    /// Flow control right now: every channel's window and unread frames, and while we serve
    /// replicator streams, their queues. Cheap; for watching that buffers stay bounded.
    pub fn flow(&self) -> Flow {
        Flow { channels: self.channel_flow(), replicate: replicate::flow(self) }
    }

    pub async fn status(&self) -> Result<Status> {
        let (reply, rx) = oneshot::channel();
        self.command(Command::Status { reply }).await?;
        let (mut connections, reservations, relays) = rx.await.map_err(|_| Error::Shutdown)?;
        let tags = lock(&self.tags);
        for c in &mut connections {
            c.purposes.extend(tags.get(&c.peer).into_iter().flat_map(|t| t.keys().cloned()));
            c.purposes.sort();
            c.purposes.dedup();
        }
        drop(tags);
        let traffic = lock(&self.meter).traffic.clone();
        let relaying = self.relaying.load(Ordering::Relaxed);
        Ok(Status { peer_id: self.peer_id, connections, reservations, traffic, relays, relaying })
    }

    /// Marks `peer` as used for `purpose` (shown in [`Status`] and the graph) until the returned
    /// [`Tag`] is dropped. Channels tag their peer with their protocol themselves.
    pub fn tag(&self, peer: PeerId, purpose: impl Into<String>) -> Tag {
        let purpose = purpose.into();
        *lock(&self.tags).entry(peer).or_default().entry(purpose.clone()).or_default() += 1;
        Tag { tags: self.tags.clone(), peer, purpose }
    }

    pub fn ledger(&self) -> Ledger {
        lock(&self.ledger).clone()
    }

    /// Peers we've been connected to, to persist and pass back in [`Config::peers`] next run.
    pub fn peer_book(&self) -> PeerBook {
        lock(&self.peer_book).clone()
    }

    /// Buys about `bytes` of credit from `relay` with proof-of-work (SHA-256 with leading zero
    /// bits). Returns the credit granted. Solving runs on a blocking thread. Fails without solving
    /// once this hour's [`metering::POW_BUDGET`] for `relay` is spent.
    pub async fn buy_credit(&self, relay: PeerId, bytes: u64) -> Result<u64> {
        buy_credit(&self.downgrade(), relay, bytes).await
    }

    async fn metering(&self, peer: PeerId, request: metering::Request) -> Result<metering::Response> {
        let (reply, rx) = oneshot::channel();
        self.command(Command::Metering { peer, request, reply }).await?;
        match rx.await.map_err(|_| Error::Shutdown)?? {
            metering::Response::Rejected(why) => Err(Error::Metering(why)),
            response => Ok(response),
        }
    }

    async fn command(&self, command: Command) -> Result<()> {
        self.commands.send(command).await.map_err(|_| Error::Shutdown)
    }
}

/// [`Node::buy_credit`], holding the node only while it talks to `relay`: solving doesn't keep a
/// dropped node alive, and stops once the node is gone.
async fn buy_credit(weak: &WeakNode, relay: PeerId, bytes: u64) -> Result<u64> {
    let node = weak.upgrade().ok_or(Error::Shutdown)?;
    let challenge = match node.metering(relay, metering::Request::Challenge { bytes }).await? {
        // Only solve what pays `relay` for us; anything else would be work relayed for someone else.
        metering::Response::Challenge(challenge) if challenge.issuer == relay && challenge.payer == node.peer_id => challenge,
        other => return Err(Error::Metering(format!("expected a challenge, got {other:?}"))),
    };
    if !lock(&node.ledger).spend_pow(relay, challenge.difficulty, metering::unix_hour()) {
        return Err(Error::Metering(format!("this hour's proof-of-work budget for {relay} is spent")));
    }
    drop(node);
    let (nonce, promised) = (challenge.nonce, challenge.bytes);
    #[cfg(not(target_arch = "wasm32"))]
    let counter = solve_while_running(weak, challenge).await?;
    #[cfg(target_arch = "wasm32")]
    let counter = solve_in_browser(&challenge).await;
    let node = weak.upgrade().ok_or(Error::Shutdown)?;
    // A valid solution to the relay's own challenge: anything short of what it promised is on it.
    let cheated = || lock(&node.relay_book).record(&relay, Err(autorelay::Bad::Cheated));
    match node.metering(relay, metering::Request::Solution { nonce, counter }).await {
        Ok(metering::Response::Credited { bytes }) => {
            lock(&node.ledger).record_paid(relay, bytes);
            lock(&node.relay_book).record(&relay, if bytes >= promised { Ok(()) } else { Err(autorelay::Bad::Cheated) });
            // It may have refused circuits for our debt: those dials may go again at once.
            node.command(Command::ForgetDialFailures { via: relay }).await?;
            Ok(bytes)
        }
        Ok(other) => {
            cheated();
            Err(Error::Metering(format!("solution not accepted: {other:?}")))
        }
        Err(Error::Metering(why)) => {
            cheated();
            Err(Error::Metering(format!("solution not accepted: {why}")))
        }
        Err(e) => Err(e),
    }
}

/// Hashes per slice of a native solve (~0.1 s optimized): how long a stopped node waits for it.
#[cfg(not(target_arch = "wasm32"))]
const SOLVE_SLICE: u64 = 1 << 20;

/// Solves on blocking threads, a slice at a time, until solved or the node is gone (shut down,
/// or every handle dropped).
#[cfg(not(target_arch = "wasm32"))]
async fn solve_while_running(weak: &WeakNode, challenge: metering::Challenge) -> Result<u64> {
    let challenge = Arc::new(challenge);
    let mut start = 0;
    loop {
        if weak.upgrade().is_none_or(|node| node.commands.is_closed()) {
            return Err(Error::Shutdown);
        }
        let slice = challenge.clone();
        let found = tokio::task::spawn_blocking(move || slice.solve_in(start, SOLVE_SLICE))
            .await
            .map_err(|e| Error::Metering(format!("proof-of-work task: {e}")))?;
        if let Some(counter) = found {
            return Ok(counter);
        }
        start += SOLVE_SLICE;
    }
}

/// rustls needs a process-wide crypto provider, and can't pick one when an app links both of its
/// backends (libp2p's aws-lc-rs next to e.g. webrtc-rs' ring); Arti then panics. Install aws-lc-rs
/// unless the app already chose one.
#[cfg(not(target_arch = "wasm32"))]
fn ensure_crypto_provider() {
    if rustls::crypto::CryptoProvider::get_default().is_none()
        && rustls::crypto::aws_lc_rs::default_provider().install_default().is_err()
    {
        tracing::debug!("another thread installed a rustls crypto provider first");
    }
}

/// `/…/p2p/<relay>/p2p-circuit/p2p/<peer>` → (relay, `/…/p2p/<relay>`).
fn relay_of(addr: &Multiaddr) -> Option<(PeerId, Multiaddr)> {
    let relay_addr: Multiaddr = addr.iter().take_while(|p| *p != Protocol::P2pCircuit).collect();
    if relay_addr.len() == addr.len() {
        return None; // not a circuit address
    }
    match relay_addr.iter().last() {
        Some(Protocol::P2p(relay)) => Some((relay, relay_addr)),
        _ => None,
    }
}

/// Arti's state for a node with this key: the platform's data dir (temp dir without one).
#[cfg(not(target_arch = "wasm32"))]
fn default_tor_dir(keypair: &Keypair) -> std::path::PathBuf {
    let base = dirs::data_dir().unwrap_or_else(std::env::temp_dir);
    base.join("libp2p-rtc").join("tor").join(keypair.public().to_peer_id().to_string())
}

fn is_onion(addr: &Multiaddr) -> bool {
    addr.iter().any(|p| matches!(p, Protocol::Onion3(_)))
}

#[cfg(not(target_arch = "wasm32"))]
async fn build_swarm(
    config: &Config,
    ledger: &Shared<Ledger>,
    relaying: &Arc<AtomicBool>,
    mut extra: Extra,
    permits: platform::CircuitPermits,
    pipes: onionrelay::Dialer,
) -> Result<Swarm<Behaviour>> {
    let setup = |e: &dyn std::fmt::Display| Error::Setup(e.to_string());
    let relay_limits = config.relay.clone();
    let hole_punching = config.hole_punching;
    let (upnp, mdns) = (config.upnp, config.mdns);
    let idle_timeout = config.idle_timeout;
    // The builder's phases have different types; the rest of the chain is identical.
    macro_rules! finish {
        ($builder:expr, $relay_client:expr) => {
            $builder
                .with_behaviour(|key| {
                    let features = Features { hole_punching, upnp, mdns };
                    behaviour(key, Some($relay_client), relay_limits.as_ref(), ledger, relaying, features)
                })
                .map_err(|e| setup(&e))?
                .with_swarm_config(|c| c.with_idle_connection_timeout(idle_timeout))
                .build()
        };
    }

    #[cfg(not(target_arch = "wasm32"))]
    if config.onion_only {
        let tor = extra.tor.take().expect("Tor transport is always built");
        return Ok(libp2p::SwarmBuilder::with_existing_identity(config.keypair.clone())
            .with_tokio()
            .with_other_transport(|key| upgrade_tor(tor, key))
            .map_err(|e| setup(&e))?
            .with_behaviour(|key| behaviour(key, None, None, ledger, relaying, Features::default()))
            .map_err(|e| setup(&e))?
            .with_swarm_config(|c| c.with_idle_connection_timeout(idle_timeout))
            .build());
    }

    extra.plain_websocket = !config.dns;
    // The relay client by hand, not the builder's: its transport goes behind the circuit gate.
    let (relay_transport, relay_client) = relay::client::new(config.keypair.public().to_peer_id());
    let gated = platform::DialFilter { inner: relay_transport, allow: Box::new(move |a| permits.allows(a)) };
    let builder = libp2p::SwarmBuilder::with_existing_identity(config.keypair.clone())
        .with_tokio()
        .with_tcp(tcp::Config::default().nodelay(true), noise::Config::new, yamux::Config::default)
        .map_err(|e| setup(&e))?
        .with_quic()
        .with_other_transport(|key| {
            use libp2p::Transport as _;
            let or = |a: Muxed, b: Muxed| a.or_transport(b).map(|either, _| either.into_inner()).boxed();
            // Onion pipes, then circuits: their addresses start with the relay's, which the
            // others would dial, and onion pipes' look like circuits.
            Ok::<_, BoxError>(or(secure(pipes, key)?, or(secure(gated, key)?, extra.transport(key)?)))
        })
        .map_err(|e| setup(&e))?;
    Ok(if config.dns && !config.dns_servers.is_empty() {
        let servers = config.dns_servers.iter().map(|&ip| hickory_resolver::config::NameServerConfig::udp_and_tcp(ip));
        let resolver = libp2p::dns::ResolverConfig::from_parts(None, Vec::new(), servers.collect());
        finish!(builder
            .with_dns_config(resolver, libp2p::dns::ResolverOpts::default())
            .with_websocket(noise::Config::new, yamux::Config::default)
            .await
            .map_err(|e| setup(&e))?, relay_client)
    } else if config.dns {
        // Reads the system resolver config; fails where there is none (e.g. the Nix build sandbox).
        // Websockets go outside DNS: TLS needs the name a `/dns4/…/tls/ws` address dials.
        finish!(builder
            .with_dns()
            .map_err(|e| setup(&e))?
            .with_websocket(noise::Config::new, yamux::Config::default)
            .await
            .map_err(|e| setup(&e))?, relay_client)
    } else {
        finish!(builder, relay_client)
    })
}

/// Transports besides TCP and QUIC, in one: where the builder has a single slot for them.
#[cfg(not(target_arch = "wasm32"))]
struct Extra {
    /// `/ws` without DNS (with DNS, the builder's websocket transport does `/ws` and `/tls/ws`).
    plain_websocket: bool,
    /// Taken by onion-only mode, which uses it alone.
    #[cfg(not(target_arch = "wasm32"))]
    tor: Option<tor::TorTransport>,
    /// Serves `/tls/ws` with nodetrust's certificate, swapped in place on renewal.
    #[cfg(feature = "nodetrust")]
    cert: Option<nodetrust::wss::CertHandle>,
}

#[cfg(not(target_arch = "wasm32"))]
type Muxed = libp2p::core::transport::Boxed<(PeerId, libp2p::core::muxing::StreamMuxerBox)>;
#[cfg(not(target_arch = "wasm32"))]
type BoxError = Box<dyn std::error::Error + Send + Sync>;

#[cfg(not(target_arch = "wasm32"))]
impl Extra {
    fn transport(self, key: &Keypair) -> std::result::Result<Muxed, BoxError> {
        use libp2p::Transport as _;
        let or = |a: Muxed, b: Muxed| a.or_transport(b).map(|either, _| either.into_inner()).boxed();
        let mut transport: Muxed = libp2p::core::transport::dummy::DummyTransport::new().boxed();
        if self.plain_websocket {
            let ws = libp2p::websocket::Config::new(tcp::tokio::Transport::new(tcp::Config::default().nodelay(true)));
            transport = or(secure(ws, key)?, transport);
        }
        #[cfg(feature = "nodetrust")]
        if let Some(cert) = self.cert {
            transport = or(secure(nodetrust::wss::WssListener::new(cert).map_err(|e| e.to_string())?, key)?, transport);
        }
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(tor) = self.tor {
            transport = or(transport, upgrade_tor(tor, key)?);
        }
        Ok(transport)
    }
}

/// Noise and yamux over a raw transport.
#[cfg(not(target_arch = "wasm32"))]
fn secure<T>(transport: T, key: &Keypair) -> std::result::Result<Muxed, BoxError>
where
    T: libp2p::Transport + Send + Unpin + 'static,
    T::Output: futures::AsyncRead + futures::AsyncWrite + Unpin + Send + 'static,
    T::Error: Send + Sync,
    T::Dial: Send,
    T::ListenerUpgrade: Send,
{
    use libp2p::Transport as _;
    Ok(transport
        .upgrade(libp2p::core::upgrade::Version::V1)
        .authenticate(noise::Config::new(key)?)
        .multiplex(yamux::Config::default())
        .map(|(peer, muxer), _| (peer, libp2p::core::muxing::StreamMuxerBox::new(muxer)))
        .boxed())
}

#[cfg(not(target_arch = "wasm32"))]
fn upgrade_tor(
    tor: tor::TorTransport,
    key: &Keypair,
) -> std::result::Result<
    libp2p::core::transport::Boxed<(PeerId, libp2p::core::muxing::StreamMuxerBox)>,
    Box<dyn std::error::Error + Send + Sync>,
> {
    use libp2p::Transport as _;
    Ok(tor
        .upgrade(libp2p::core::upgrade::Version::V1)
        .authenticate(noise::Config::new(key)?)
        .multiplex(yamux::Config::default())
        .map(|(peer, muxer), _| (peer, libp2p::core::muxing::StreamMuxerBox::new(muxer)))
        .boxed())
}

/// Browsers dial secure websockets (the only sockets they have) and are reached through relay
/// circuits; they can't listen, punch holes or relay.
#[cfg(target_arch = "wasm32")]
fn build_swarm(
    config: &Config,
    ledger: &Shared<Ledger>,
    relaying: &Arc<AtomicBool>,
    permits: platform::CircuitPermits,
    pipes: onionrelay::Dialer,
) -> Result<Swarm<Behaviour>> {
    use libp2p::Transport as _;
    type Muxed = libp2p::core::transport::Boxed<(PeerId, libp2p::core::muxing::StreamMuxerBox)>;
    type BoxError = Box<dyn std::error::Error + Send + Sync>;
    let setup = |e: &dyn std::fmt::Display| Error::Setup(e.to_string());
    // The relay client by hand, not the builder's: its transport goes behind the circuit gate.
    let (relay_transport, relay_client) = relay::client::new(config.keypair.public().to_peer_id());
    Ok(libp2p::SwarmBuilder::with_existing_identity(config.keypair.clone())
        .with_wasm_bindgen()
        .with_other_transport(|key| {
            let loopback = platform::page_on_loopback();
            let websocket = platform::DialFilter {
                inner: libp2p::websocket_websys::Transport::default(),
                allow: Box::new(move |a| platform::browser_dialable(a, loopback)),
            };
            let relayed = platform::DialFilter { inner: relay_transport, allow: Box::new(move |a| permits.allows(a)) };
            let websocket: Muxed = websocket
                .upgrade(libp2p::core::upgrade::Version::V1)
                .authenticate(noise::Config::new(key)?)
                .multiplex(yamux::Config::default())
                .map(|(peer, muxer), _| (peer, libp2p::core::muxing::StreamMuxerBox::new(muxer)))
                .boxed();
            let relayed: Muxed = relayed
                .upgrade(libp2p::core::upgrade::Version::V1)
                .authenticate(noise::Config::new(key)?)
                .multiplex(yamux::Config::default())
                .map(|(peer, muxer), _| (peer, libp2p::core::muxing::StreamMuxerBox::new(muxer)))
                .boxed();
            let pipes: Muxed = pipes
                .upgrade(libp2p::core::upgrade::Version::V1)
                .authenticate(noise::Config::new(key)?)
                .multiplex(yamux::Config::default())
                .map(|(peer, muxer), _| (peer, libp2p::core::muxing::StreamMuxerBox::new(muxer)))
                .boxed();
            let or = |a: Muxed, b: Muxed| a.or_transport(b).map(|either, _| either.into_inner()).boxed();
            // Onion pipes, then circuits: their addresses start with the relay's, which websockets
            // would dial, and onion pipes' look like circuits.
            Ok::<_, BoxError>(or(pipes, or(relayed, websocket)))
        })
        .map_err(|e| setup(&e))?
        .with_behaviour(|key| behaviour(key, Some(relay_client), None, ledger, relaying, Features::default()))
        .map_err(|e| setup(&e))?
        .with_swarm_config(|c| c.with_idle_connection_timeout(config.idle_timeout))
        .build())
}

/// Clearnet extras; all off in onion-only mode.
#[derive(Default, Clone, Copy)]
struct Features {
    hole_punching: bool,
    upnp: bool,
    mdns: bool,
}

/// `relay_client` is `None` in onion-only mode, which also turns off DCUtR and AutoNAT.
fn behaviour(
    key: &Keypair,
    relay_client: Option<relay::client::Behaviour>,
    relay_limits: Option<&RelayLimits>,
    ledger: &Shared<Ledger>,
    relaying: &Arc<AtomicBool>,
    features: Features,
) -> Behaviour {
    let peer_id = key.public().to_peer_id();
    let clearnet = relay_client.is_some();
    // Admission: refuse reservations and circuits while we don't relay (not reachable yet), and
    // from peers past their allowance.
    let gate = |terms: Terms| {
        let (ledger, relaying) = (ledger.clone(), relaying.clone());
        Box::new(move |peer: PeerId, _: &Multiaddr, _: web_time::Instant| {
            if !relaying.load(Ordering::Relaxed) {
                return false;
            }
            let allowed = lock(&ledger).may_relay_for(&peer, &terms);
            if !allowed {
                tracing::info!(%peer, "refusing to relay: credit used up");
            }
            allowed
        })
    };
    Behaviour {
        relay_client: relay_client.into(),
        relay_server: relay_limits
            .map(|l| {
                // libp2p's default rate limits (per IP: a burst of 60, then one a minute, denials
                // included) starve every peer behind a shared address (households, CGNAT) as soon
                // as one of them retries an unreachable peer. Credit meters the relay; these only
                // stop floods.
                let n = |v: u32| std::num::NonZeroU32::new(v).expect("non-zero");
                let mut config = relay::Config {
                    max_circuit_bytes: l.max_circuit_bytes,
                    max_circuit_duration: l.max_circuit_duration,
                    max_circuits: l.max_circuits,
                    max_circuits_per_peer: l.max_circuits_per_peer,
                    max_reservations: l.max_reservations,
                    reservation_rate_limiters: Vec::new(),
                    circuit_src_rate_limiters: Vec::new(),
                    ..Default::default()
                }
                // Per peer first: a peer it refuses doesn't use up its address's share.
                .reservation_rate_per_peer(n(30), Duration::from_secs(2 * 60))
                .reservation_rate_per_ip(n(120), Duration::from_secs(10))
                .circuit_src_per_peer(n(30), Duration::from_secs(10))
                .circuit_src_per_ip(n(300), Duration::from_secs(1));
                config.reservation_rate_limiters.push(gate(l.terms.clone()));
                config.circuit_src_rate_limiters.push(gate(l.terms.clone()));
                // We charge what we carry, as we carry it: each side for what it sends. One far past
                // its allowance has its circuits cut (see `Ledger::may_keep_relaying`).
                let (ledger, terms) = (ledger.clone(), l.terms.clone());
                config.circuit_bytes = Some(Arc::new(move |sender: PeerId, _: PeerId, bytes: u64| {
                    let mut ledger = lock(&ledger);
                    ledger.record_relayed(sender, bytes);
                    let keep = ledger.may_keep_relaying(&sender, &terms);
                    if !keep {
                        tracing::info!(peer = %sender, "cutting a circuit: credit used up");
                    }
                    keep
                }));
                relay::Behaviour::new(peer_id, config)
            })
            .into(),
        dcutr: (clearnet && features.hole_punching).then(|| platform::dcutr(peer_id)).flatten().into(),
        identify: identify::Behaviour::new(identify::Config::new(IDENTIFY_PROTOCOL.into(), key.public())),
        autonat_client: clearnet.then(platform::autonat_client).flatten().into(),
        // AutoNAT v2 servers dial back out, which works from behind a NAT too: every node helps.
        autonat_server: clearnet.then(platform::autonat_server).flatten().into(),
        ping: ping::Behaviour::default(),
        stream: libp2p_stream::Behaviour::new(),
        metering: request_response::cbor::Behaviour::new(
            [(METERING_PROTOCOL, ProtocolSupport::Full)],
            request_response::Config::default(),
        ),
        pex: request_response::cbor::Behaviour::new([(mesh::PEX_PROTOCOL, ProtocolSupport::Full)], request_response::Config::default()),
        topic_relay: request_response::cbor::Behaviour::new([(topicrelay::PROTOCOL, ProtocolSupport::Full)], request_response::Config::default()),
        pex2: request_response::cbor::Behaviour::new([(mesh::PEX2_PROTOCOL, ProtocolSupport::Full)], request_response::Config::default()),
        trust_exchange: request_response::cbor::Behaviour::new(
            [(wot::EXCHANGE_PROTOCOL, ProtocolSupport::Full)],
            request_response::Config::default(),
        ),
        relay_exchange: request_response::cbor::Behaviour::new(
            [(announce::EXCHANGE_PROTOCOL, ProtocolSupport::Full)],
            request_response::Config::default(),
        ),
        gossipsub: {
            let config = gossipsub::ConfigBuilder::default()
                .support_floodsub()
                // Floodsub messages carry no signature; our payloads are signed envelopes anyway.
                .validation_mode(gossipsub::ValidationMode::Permissive)
                .max_transmit_size(64 * 1024)
                .build()
                .expect("valid gossipsub config");
            let mut gossipsub = gossipsub::Behaviour::new(gossipsub::MessageAuthenticity::Signed(key.clone()), config)
                .expect("signed gossipsub with a keypair");
            for topic in [announce::topic(), discovery::topic(), wot::flags_topic()] {
                gossipsub.subscribe(&topic).expect("subscribing to a valid topic");
            }
            // nodetrust's announcements: `/tls/ws` addresses of peers with certificates.
            #[cfg(feature = "nodetrust")]
            gossipsub.subscribe(&nodetrust::discovery::topic()).expect("subscribing to a valid topic");
            gossipsub
        },
        upnp: (clearnet && features.upnp).then(platform::upnp).flatten().into(),
        mdns: (clearnet && features.mdns).then(|| platform::mdns(peer_id)).flatten().into(),
        kad: clearnet
            .then(|| {
                let mut config = kad::Config::new(discovery::KAD_PROTOCOL);
                config.set_record_ttl(Some(discovery::RECORD_TTL));
                config.set_publication_interval(Some(discovery::REPUBLISH));
                // Anyone can PUT; we only store records their peer signed (see on_kad_event).
                config.set_record_filtering(kad::StoreInserts::FilterBoth);
                // Only identify adds peers (with their direct addresses): on connect, libp2p would
                // insert the address we dialled, a relay circuit when that's how we reached them.
                config.set_kbucket_inserts(kad::BucketInserts::Manual);
                // Above the 16 KiB default: replies list peers with their addresses, and nodes
                // from before DHT_PEER_ADDRS listed every address their peers had.
                config.set_max_packet_size(64 * 1024);
                kad::Behaviour::with_config(peer_id, kad::store::MemoryStore::new(peer_id), config)
            })
            .into(),
    }
}

/// Browsers: solves proof-of-work challenges off the page's thread, e.g. in a Web Worker (the
/// SDK sets one up). Resolves to the counter, or `None` if it couldn't. Native nodes solve on a
/// blocking thread and don't use it.
pub type PowSolver = std::rc::Rc<dyn Fn(metering::Challenge) -> futures::future::LocalBoxFuture<'static, Option<u64>>>;

thread_local! {
    static POW_SOLVER: std::cell::RefCell<Option<PowSolver>> = const { std::cell::RefCell::new(None) };
}

/// Sets the [`PowSolver`] every node in this page (thread) buys relay credit with.
pub fn set_pow_solver(solver: PowSolver) {
    POW_SOLVER.with(|s| *s.borrow_mut() = Some(solver));
}

/// With the [`PowSolver`] if there is one. Without, or if it fails, in slices on the page's thread
/// with the event loop running in between: in one go, a large purchase froze the page for
/// minutes ("Page unresponsive").
#[cfg(target_arch = "wasm32")]
async fn solve_in_browser(challenge: &metering::Challenge) -> u64 {
    // The solver holds JS values, which aren't Send: it runs as a task of its own, and only the
    // answer crosses over (callers' futures must be Send for native builds).
    let answer = POW_SOLVER.with(|s| s.borrow().clone()).map(|solver| {
        let (tx, rx) = oneshot::channel();
        let solving = solver(challenge.clone());
        rt::spawn(async move {
            let _ = tx.send(solving.await);
        });
        rx
    });
    if let Some(answer) = answer {
        match answer.await {
            Ok(Some(counter)) if challenge.is_solved_by(counter) => return counter,
            got => tracing::warn!(?got, "the proof-of-work solver failed; solving on the page's thread, in slices"),
        }
    }
    const SLICE: u64 = 50_000;
    let mut start = 0;
    loop {
        if let Some(counter) = challenge.solve_in(start, SLICE) {
            return counter;
        }
        start += SLICE;
        rt::sleep(Duration::ZERO).await;
    }
}

fn random_u64() -> u64 {
    let mut bytes = [0u8; 8];
    getrandom::fill(&mut bytes).expect("OS randomness");
    u64::from_le_bytes(bytes)
}

/// The event loop's half of metering: issuing receipts as a payer, answering as a relay.
struct Metering {
    keypair: Keypair,
    /// `Some` if we may relay for others; `relaying` says whether we do now.
    terms: Option<Terms>,
    relaying: Arc<AtomicBool>,
    ledger: Shared<Ledger>,
    meter: Shared<Meter>,
    /// Our receipts' epoch for this run.
    epoch: u64,
    requests: HashMap<OutboundRequestId, oneshot::Sender<Result<metering::Response>>>,
}

impl Metering {
    /// Receipts for relays we've sent more through since the last one.
    fn due_receipts(&mut self) -> Vec<metering::SignedReceipt> {
        let payer = self.keypair.public().to_peer_id();
        let due: Vec<(PeerId, u64)> = {
            let mut meter = lock(&self.meter);
            let due: Vec<_> = meter
                .sent
                .iter()
                .filter(|(relay, sent)| meter.receipted.get(relay) != Some(sent))
                .map(|(relay, sent)| (*relay, *sent))
                .collect();
            meter.receipted.extend(due.iter().copied());
            due
        };
        due.into_iter()
            .map(|(relay, bytes)| {
                let receipt = Receipt { relay, payer, epoch: self.epoch, bytes };
                lock(&self.ledger).record_issued(&receipt);
                receipt.sign(&self.keypair)
            })
            .collect()
    }

    fn answer(&self, us: PeerId, peer: PeerId, request: metering::Request) -> metering::Response {
        use metering::Response;
        let mut ledger = lock(&self.ledger);
        let result = match request {
            metering::Request::Receipt(signed) => Ledger::check_receipt(us, peer, &signed).map(|_| Response::Accepted),
            metering::Request::Challenge { bytes } => match &self.terms {
                Some(terms) if self.relaying.load(Ordering::Relaxed) => {
                    ledger.issue_challenge(us, peer, bytes, terms).map(Response::Challenge)
                }
                _ => return Response::Rejected("not a relay".into()),
            },
            metering::Request::Solution { nonce, counter } => {
                ledger.redeem(peer, nonce, counter).map(|bytes| Response::Credited { bytes })
            }
        };
        result.unwrap_or_else(|e| Response::Rejected(e.to_string()))
    }
}

struct EventLoop {
    swarm: Swarm<Behaviour>,
    commands: mpsc::Receiver<Command>,
    events: mpsc::UnboundedSender<Event>,
    /// Tells channels a connection to a peer closed (see `channel::Resumable::closed`).
    closed: tokio::sync::broadcast::Sender<(PeerId, ConnectionId)>,
    /// Each peer's connections and dials, in one place (see `PeerState`).
    peers: HashMap<PeerId, PeerState>,
    reservations: HashMap<PeerId, (ListenerId, Multiaddr, oneshot::Sender<Result<Multiaddr>>)>,
    metering: Metering,
    /// Relay listeners we asked for, and the relays that accepted (active reservations).
    reservation_listeners: HashMap<ListenerId, PeerId>,
    reserved: HashSet<PeerId>,
    /// Our limits when relaying, which we announce, and whether we relay only while reachable.
    relay: Option<(RelayLimits, bool)>,
    /// Peers on the local network (mDNS) and their addresses there.
    lan: HashMap<PeerId, Vec<Multiaddr>>,
    /// Mesh dials in flight, and peers not to dial for the mesh again until then (see `mesh`).
    mesh_dialing: HashMap<PeerId, rt::Instant>,
    mesh_backoff: HashMap<PeerId, rt::Instant>,
    /// Hole punches that worked and that failed, for [`probe::Nat`].
    punches: (u32, u32),
    /// Peers we may reach through relay circuits (see `platform::CircuitPermits`).
    circuit_permits: platform::CircuitPermits,
    peer_book: Shared<PeerBook>,
    mesh_peers: usize,
    /// Reservations and circuits we hold for each peer, as a relay.
    relaying_for: HashMap<PeerId, usize>,
    /// How full we are as a relay, and what we announce of it.
    relay_load: RelayLoad,
    /// Our operator family's key (`Config::relay_family`).
    relay_family: Option<Keypair>,
    /// `Node::listen` calls waiting for their listener's first address.
    listening: HashMap<ListenerId, oneshot::Sender<Result<Multiaddr>>>,
    /// Our nodetrust names (see `Command::SetTrusted`).
    #[cfg(feature = "nodetrust")]
    trusted: Vec<Multiaddr>,
    /// Peers we heard of through peer exchange, at most `mesh::REMEMBER`.
    pex: HashMap<PeerId, Vec<Multiaddr>>,
    last_announced: Option<rt::Instant>,
    /// Our latest announcement, signed: we hand it out on relay exchange too.
    own_announcement: Option<Vec<u8>>,
    /// Peers we asked for relays, and when (see `Command::AskForRelays`).
    relays_asked: HashMap<PeerId, rt::Instant>,
    /// The web of trust, shared with the node handles.
    wot: Shared<wot::Wot>,
    /// Relays heard on the relay topic, by relay.
    announced: HashMap<PeerId, announce::Announcement>,
    /// Peer records heard on the peers topic or found in the DHT.
    peer_records: HashMap<PeerId, discovery::PeerRecord>,
    /// The addresses we last published, and when; when we last flooded our record.
    published: Option<(Vec<Multiaddr>, rt::Instant)>,
    last_flooded: Option<rt::Instant>,
    /// Peers subscribed to (peers topic, relay topic) since we last flooded there.
    newcomers: (bool, bool),
    /// Whether a DHT server stored our current record, and whether we know any DHT server.
    dht_stored: bool,
    dht_known: bool,
    /// DHT lookups in flight.
    resolving: HashMap<kad::QueryId, (PeerId, oneshot::Sender<Vec<Multiaddr>>)>,
    /// App topics we're subscribed to: the app's name and its subscriptions.
    app_topics: HashMap<gossipsub::TopicHash, (String, Vec<(u64, mpsc::Sender<TopicMessage>)>)>,
    /// As a relay: app topics we carry for peers (see `topicrelay`).
    carried: topicrelay::Carried,
    /// App topics we provide in the DHT, as a relay.
    providing: HashSet<gossipsub::TopicHash>,
    /// As a relay: peers whose gossip we ignore until they pay for carrying their topics.
    topic_blocked: HashSet<PeerId>,
    /// As a peer behind relays: the topics we last asked each relay to carry.
    joined: HashMap<PeerId, Vec<String>>,
    /// Relays that asked us to pay for carrying our topics, and how much (see `pay_for_topics`).
    topic_pay: Option<mpsc::UnboundedSender<(PeerId, u64)>>,
}

/// What a relay announced, for the app: its family only if it checks out (decoding dropped one
/// that doesn't).
fn announced_relay(relay: PeerId, a: &announce::Announcement) -> AnnouncedRelay {
    AnnouncedRelay {
        relay,
        addrs: a.addrs.clone(),
        limits: a.limits.clone(),
        load: a.load,
        family: a.family.as_ref().and_then(|f| f.verify(relay)),
        seq: a.seq,
    }
}

/// How full we are as a relay (plans/relay-selection.md, §3).
#[derive(Default)]
struct RelayLoad {
    reservations: usize,
    circuits: usize,
    /// Replicator streams' share of their limits, in percent (see `replicate::serve`).
    replicate: Arc<std::sync::atomic::AtomicU8>,
    /// Onion pipes' share of their limits, in percent (see `onionrelay::serve`).
    onion: Arc<std::sync::atomic::AtomicU8>,
    /// What we announce.
    level: Load,
}

impl RelayLoad {
    /// The fullest of our limits, 0 to 1.
    fn fill(&self, limits: &RelayLimits) -> f64 {
        let share = |n: usize, max: usize| if max == 0 { 1.0 } else { n as f64 / max as f64 };
        let replicate = f64::from(self.replicate.load(Ordering::Relaxed)) / 100.0;
        let onion = f64::from(self.onion.load(Ordering::Relaxed)) / 100.0;
        share(self.reservations, limits.max_reservations).max(share(self.circuits, limits.max_circuits)).max(replicate).max(onion)
    }
}

impl EventLoop {
    /// Brings the load level we announce up to date; a change is announced as soon as the gap
    /// between announcements allows (it floods the network).
    fn check_load(&mut self) {
        let Some((limits, _)) = &self.relay else { return };
        let level = self.relay_load.level.next(self.relay_load.fill(limits));
        if level != self.relay_load.level {
            tracing::info!(?level, "relay load changed");
            self.relay_load.level = level;
            self.newcomers.1 = true; // announce at the next chance (greet_newcomers)
            self.greet_newcomers();
        }
    }

    fn new(
        swarm: Swarm<Behaviour>,
        commands: mpsc::Receiver<Command>,
        events: mpsc::UnboundedSender<Event>,
        metering: Metering,
        relay: Option<(RelayLimits, bool)>,
        closed: tokio::sync::broadcast::Sender<(PeerId, ConnectionId)>,
    ) -> Self {
        Self {
            swarm,
            commands,
            events,
            closed,
            peers: HashMap::new(),
            reservations: HashMap::new(),
            metering,
            reservation_listeners: HashMap::new(),
            reserved: HashSet::new(),
            relay,
            lan: HashMap::new(),
            mesh_dialing: HashMap::new(),
            mesh_backoff: HashMap::new(),
            punches: (0, 0),
            circuit_permits: platform::CircuitPermits::default(),
            peer_book: Arc::default(),
            mesh_peers: 0,
            pex: HashMap::new(),
            listening: HashMap::new(),
            #[cfg(feature = "nodetrust")]
            trusted: Vec::new(),
            relaying_for: HashMap::new(),
            relay_load: RelayLoad::default(),
            relay_family: None,
            last_announced: None,
            own_announcement: None,
            relays_asked: HashMap::new(),
            wot: Arc::default(),
            announced: HashMap::new(),
            peer_records: HashMap::new(),
            published: None,
            last_flooded: None,
            dht_stored: false,
            newcomers: (false, false),
            dht_known: false,
            resolving: HashMap::new(),
            app_topics: HashMap::new(),
            carried: topicrelay::Carried::default(),
            providing: HashSet::new(),
            topic_blocked: HashSet::new(),
            joined: HashMap::new(),
            topic_pay: None,
        }
    }

    async fn run(mut self) {
        let mut receipts = rt::interval(RECEIPT_INTERVAL);
        let mut announcements = rt::interval(announce::INTERVAL);
        let mut records = rt::interval(discovery::CHECK);
        let mut mesh = rt::interval(mesh::TICK);
        let mut rejoin = rt::interval(topicrelay::REJOIN);
        let mut provide = rt::interval(topicrelay::PROVIDE_EVERY);
        loop {
            tokio::select! {
                command = self.commands.recv() => match command {
                    Some(Command::Shutdown(reply)) => {
                        drop(self); // closes every listener and connection
                        let _ = reply.send(());
                        return;
                    }
                    Some(command) => self.on_command(command),
                    None => return, // every Node handle dropped
                },
                event = self.swarm.select_next_some() => self.on_swarm_event(event),
                _ = receipts.tick() => {
                    for signed in self.metering.due_receipts() {
                        let relay = signed.receipt.relay;
                        self.swarm.behaviour_mut().metering.send_request(&relay, metering::Request::Receipt(signed));
                    }
                }
                _ = announcements.tick() => {
                    self.announce();
                    #[cfg(feature = "nodetrust")]
                    self.announce_trusted();
                }
                _ = records.tick() => {
                    self.check_load();
                    self.publish_record();
                    self.greet_newcomers();
                }
                _ = mesh.tick() => self.grow_mesh(),
                _ = rejoin.tick() => {
                    self.join_relays(true);
                    let change = self.carried.expire(rt::Instant::now());
                    self.apply_carried(change);
                    self.find_topic_relays();
                }
                _ = provide.tick() => self.provide_topics(true),
            }
        }
    }

    /// Which relay (if any) `peer` is reachable through only, for charging channel traffic.
    fn update_route(&mut self, peer: PeerId) {
        let (relayed, connections) = self.peers.get(&peer).map_or((Vec::new(), 0), |p| (p.relayed(), p.connections.len()));
        let mut meter = lock(&self.metering.meter);
        match relayed.first() {
            Some((_, relay)) if relayed.len() == connections => meter.route.insert(peer, *relay),
            _ => meter.route.remove(&peer),
        };
    }

    fn emit(&self, event: Event) {
        // The app dropping its receiver just means it doesn't want events.
        let _ = self.events.send(event);
    }

    /// Connected over a connection that isn't being closed (see the ping handler).
    fn is_live(&self, peer: PeerId) -> bool {
        self.peers.get(&peer).is_some_and(|p| !p.connections.is_empty())
    }

    fn peer(&mut self, peer: PeerId) -> &mut PeerState {
        self.peers.entry(peer).or_default()
    }

    /// Forgets `peer` once nothing is left of it.
    fn tidy(&mut self, peer: PeerId) {
        if self.peers.get(&peer).is_some_and(|p| p.idle(rt::Instant::now())) {
            self.peers.remove(&peer);
        }
    }

    fn on_command(&mut self, command: Command) {
        match command {
            Command::Connections { peer, reply } => {
                let connections = self.peers.get(&peer).map_or(Vec::new(), |p| p.connections.iter().map(|(id, c)| (*id, c.info.clone())).collect());
                let _ = reply.send(connections);
            }
            Command::Dial { peer, addrs, always, reply } => {
                let addrs = discovery::dial_addrs(addrs);
                if !self.is_live(peer)
                    && let Some(failed) = self.peers.get(&peer).and_then(|p| p.failure.as_ref())
                {
                    let wait = failed.until.saturating_duration_since(rt::Instant::now());
                    if !wait.is_zero() && addrs.iter().all(|a| failed.addrs.contains(a)) {
                        let error = format!("{} (not retried for another {}s)", failed.error, wait.as_secs() + 1);
                        let _ = reply.send(Err(Error::Dial(peer, error)));
                        return;
                    }
                }
                self.peer(peer).dial_addrs.extend(addrs.iter().cloned());
                if addrs.iter().any(|a| a.iter().any(|p| p == Protocol::P2pCircuit)) {
                    self.circuit_permits.allow(peer);
                }
                // Only a connection stuck closing left: libp2p still counts it as connected.
                let condition = if always || !self.is_live(peer) { PeerCondition::Always } else { PeerCondition::Disconnected };
                let opts = DialOpts::peer_id(peer).condition(condition).addresses(addrs).build();
                let id = opts.connection_id();
                match self.swarm.dial(opts) {
                    Ok(()) => self.peer(peer).dials.push((Some(id), reply)),
                    Err(DialError::DialPeerConditionFalse(_)) => {
                        if self.is_live(peer) {
                            let _ = reply.send(Ok(()));
                        } else {
                            self.peer(peer).dials.push((None, reply)); // a dial is already in flight
                        }
                    }
                    Err(e) => {
                        let _ = reply.send(Err(Error::Dial(peer, e.to_string())));
                    }
                }
            }
            Command::Reserve { relay_addr, relay, reply } => {
                let circuit = relay_addr.clone().with(Protocol::P2pCircuit);
                match self.swarm.listen_on(circuit.clone()) {
                    Ok(listener) => {
                        self.reservation_listeners.insert(listener, relay);
                        let ours = circuit.with(Protocol::P2p(*self.swarm.local_peer_id()));
                        if let Some((_, _, previous)) = self.reservations.insert(relay, (listener, ours, reply)) {
                            let _ = previous.send(Err(Error::Reservation("superseded by a newer request".into())));
                        }
                    }
                    Err(e) => {
                        let _ = reply.send(Err(Error::Reservation(e.to_string())));
                    }
                }
            }
            Command::AddExternalAddr(addr) => {
                // Unlike AutoNAT's or UPnP's confirmations, this raises no swarm event.
                self.swarm.add_external_address(addr);
                self.update_relaying();
            }
            Command::WaitIdentified { peer, reply } => {
                let state = self.peer(peer);
                if state.identified {
                    let _ = reply.send(());
                } else {
                    state.identify_waiters.push(reply);
                }
            }
            Command::Metering { peer, request, reply } => {
                let id = self.swarm.behaviour_mut().metering.send_request(&peer, request);
                self.metering.requests.insert(id, reply);
            }
            Command::Shutdown(_) => unreachable!("handled in run"),
            Command::Disconnect(peer) => {
                let _ = self.swarm.disconnect_peer_id(peer); // Err just means not connected
            }
            Command::Close(id) => {
                self.swarm.close_connection(id);
            }
            Command::PublishFlag(signed) => self.publish(wot::flags_topic(), signed),
            Command::TopicSubscribe { topic, id, tx } => {
                let ident = app_topic(&topic).expect("checked by Node::topic_subscribe");
                let entry = self.app_topics.entry(ident.hash()).or_insert_with(|| (topic, Vec::new()));
                let new = entry.1.is_empty();
                entry.1.push((id, tx));
                if new {
                    self.swarm.behaviour_mut().gossipsub.subscribe(&ident).expect("subscribing to a valid topic");
                    self.join_relays(false);
                    self.provide_topics(false);
                }
            }
            Command::TopicUnsubscribe { topic, id } => {
                let ident = app_topic(&topic).expect("checked by Node::topic_subscribe");
                if let Some((_, subs)) = self.app_topics.get_mut(&ident.hash()) {
                    subs.retain(|(sub, _)| *sub != id);
                    if subs.is_empty() {
                        self.app_topics.remove(&ident.hash());
                        if !self.carried.carries(&ident.hash()) {
                            self.swarm.behaviour_mut().gossipsub.unsubscribe(&ident);
                        }
                        self.join_relays(false);
                    }
                }
            }
            Command::TopicPublish { topic, data, reply } => {
                let ident = app_topic(&topic).expect("checked by Node::topic_publish");
                let result = match self.swarm.behaviour_mut().gossipsub.publish(ident, data) {
                    Ok(_) | Err(gossipsub::PublishError::NoPeersSubscribedToTopic | gossipsub::PublishError::Duplicate) => Ok(()),
                    Err(e) => Err(Error::Publish(e.to_string())),
                };
                let _ = reply.send(result);
            }
            Command::FetchTrust { peer } => {
                let proof = lock(&self.wot).edge_to(&peer);
                if let Some(proof) = proof {
                    self.swarm.behaviour_mut().trust_exchange.send_request(&peer, serde_bytes::ByteBuf::from(proof));
                }
            }
            Command::AskForRelays { reply } => {
                let now = rt::Instant::now();
                self.relays_asked.retain(|_, at| now.duration_since(*at) < announce::EXCHANGE_AGAIN);
                let peers: Vec<PeerId> = self.swarm.connected_peers().copied().filter(|p| !self.relays_asked.contains_key(p)).collect();
                for peer in &peers {
                    // Peers that don't speak it fail the request; that's all.
                    self.swarm.behaviour_mut().relay_exchange.send_request(peer, ());
                    self.relays_asked.insert(*peer, now);
                }
                let _ = reply.send(peers.len());
            }
            Command::ForgetDialFailures { via } => {
                for p in self.peers.values_mut() {
                    if p.failure.as_ref().is_some_and(|f| f.addrs.iter().any(|a| relay_of(a).is_some_and(|(relay, _)| relay == via))) {
                        p.failure = None;
                    }
                }
            }
            Command::ProbeTargets { reply } => {
                let us = *self.swarm.local_peer_id();
                let mut targets: HashMap<PeerId, Vec<Multiaddr>> = HashMap::new();
                for c in self.known_peers() {
                    if c.peer != us && !self.is_live(c.peer) && !c.addrs.is_empty() {
                        let addrs = targets.entry(c.peer).or_default();
                        addrs.extend(c.addrs.into_iter().filter(|a| !addrs.contains(a)).collect::<Vec<_>>());
                    }
                }
                let public = self.swarm.external_addresses().any(|a| !a.iter().any(|p| matches!(p, Protocol::P2pCircuit | Protocol::Onion3(_))));
                let nat = match self.punches {
                    _ if public => probe::Nat::Public,
                    (worked, _) if worked > 0 => probe::Nat::Cone,
                    (_, failed) if failed > 0 => probe::Nat::Symmetric,
                    _ => probe::Nat::Unknown,
                };
                let _ = reply.send((targets.into_iter().collect(), nat));
            }
            Command::Status { reply } => {
                let mut connections: Vec<ConnectionInfo> = self.peers.values().flat_map(|p| p.connections.values().map(|c| c.info.clone())).collect();
                for c in &mut connections {
                    c.purposes = self.purposes(&c.peer);
                }
                self.announced.retain(|_, a| announce::fresh(a.seq));
                let relays = self.announced.iter().map(|(relay, a)| announced_relay(*relay, a));
                let _ = reply.send((connections, self.reserved.iter().copied().collect(), relays.collect()));
            }
            Command::ListenAddrs { reply } => {
                let _ = reply.send(self.our_addrs());
            }
            Command::Listen { addr, reply } => match self.swarm.listen_on(addr.clone()) {
                Ok(id) => {
                    self.listening.insert(id, reply);
                }
                Err(e) => {
                    let _ = reply.send(Err(Error::Listen(addr, e.to_string())));
                }
            },
            #[cfg(feature = "nodetrust")]
            Command::SetTrusted(addrs) => {
                for old in std::mem::take(&mut self.trusted) {
                    self.swarm.remove_external_address(&old);
                }
                for addr in &addrs {
                    self.swarm.add_external_address(addr.clone());
                }
                self.trusted = addrs;
                self.announce_trusted();
            }
            Command::Hint { policy, reply } => {
                let (listen, external) = self.our_addrs();
                let mut addrs = discovery::hint_addrs(listen, external);
                addrs.retain(|a| policy.allows(is_onion(a)));
                let _ = reply.send(discovery::encode_hint(&discovery::sign_hint(&self.metering.keypair, &addrs)));
            }
            Command::Resolve { peer, reply } => {
                if let Some(record) = self.peer_records.get(&peer).filter(|r| r.fresh()) {
                    tracing::debug!(%peer, "resolved from a flooded record");
                    let _ = reply.send(record.addrs.clone());
                    return;
                }
                match self.swarm.behaviour_mut().kad.as_mut() {
                    Some(kad) => {
                        let query = kad.get_record(discovery::kad_key(&peer));
                        self.resolving.insert(query, (peer, reply));
                    }
                    None => {
                        let _ = reply.send(Vec::new());
                    }
                }
            }
        }
    }

    fn on_swarm_event(&mut self, event: SwarmEvent<BehaviourEvent>) {
        match event {
            SwarmEvent::ConnectionEstablished { peer_id, connection_id, endpoint, num_established, .. } => {
                self.mesh_dialing.remove(&peer_id);
                let state = self.peer(peer_id);
                state.dial_addrs.clear();
                state.failure = None;
                for (_, reply) in std::mem::take(&mut state.dials) {
                    let _ = reply.send(Ok(()));
                }
                let via = match &endpoint {
                    ConnectedPoint::Dialer { address, .. } => relay_of(address),
                    ConnectedPoint::Listener { local_addr, .. } => relay_of(local_addr),
                };
                let relayed = via.is_some();
                let addr = endpoint.get_remote_address().clone();
                let kind = match via {
                    Some((relay, _)) => {
                        lock(&self.metering.meter).relayed.insert(connection_id, relay);
                        ConnectionKind::Relayed { relay }
                    }
                    None if is_onion(&addr) => ConnectionKind::Tor,
                    None => ConnectionKind::Direct,
                };
                let info = ConnectionInfo { peer: peer_id, addr: addr.clone(), kind, rtt_ms: None, purposes: Vec::new() };
                self.peer(peer_id).connections.insert(connection_id, Conn { info, ping_failures: 0 });
                self.update_route(peer_id);
                if num_established.get() == 1 {
                    // A peer we trust: ask for its trust edges now, not at the next round.
                    let proof = lock(&self.wot).edge_to(&peer_id);
                    if let Some(proof) = proof {
                        self.swarm.behaviour_mut().trust_exchange.send_request(&peer_id, serde_bytes::ByteBuf::from(proof));
                    }
                    self.emit(Event::Connected { peer: peer_id, relayed, addr });
                }
            }
            SwarmEvent::ConnectionClosed { peer_id, connection_id, num_established, .. } => {
                let _ = self.closed.send((peer_id, connection_id)); // Err: no channels listening
                lock(&self.metering.meter).relayed.remove(&connection_id);
                let state = self.peer(peer_id);
                state.connections.remove(&connection_id);
                let punched = state.relayed().is_empty() && std::mem::take(&mut state.punched);
                if num_established == 0 {
                    state.identified = false;
                    let change = self.carried.leave(peer_id);
                    self.apply_carried(change);
                    self.joined.remove(&peer_id);
                }
                self.update_route(peer_id);
                self.tidy(peer_id);
                if punched {
                    self.emit(Event::HolePunched { peer: peer_id });
                }
                if num_established == 0 {
                    self.emit(Event::Disconnected { peer: peer_id });
                }
            }
            SwarmEvent::OutgoingConnectionError { peer_id: Some(peer), connection_id, error } => {
                if self.mesh_dialing.remove(&peer).is_some() {
                    tracing::debug!(%peer, %error, "mesh dial failed");
                    self.mesh_backoff.insert(peer, rt::Instant::now() + mesh::BACKOFF);
                }
                if self.is_live(peer) {
                    return; // e.g. a losing hole-punch attempt; the peer is reachable
                }
                let now = rt::Instant::now();
                self.peers.retain(|_, p| !p.idle(now));
                let state = self.peer(peer);
                // This dial's callers fail; the rest wait for the dials still in flight.
                let (failed, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut state.dials).into_iter().partition(|(id, _)| *id == Some(connection_id));
                let still_dialling = waiting.iter().any(|(id, _)| id.is_some());
                let waiting = if still_dialling {
                    state.dials = waiting;
                    Vec::new()
                } else {
                    if !state.dial_addrs.is_empty() {
                        let addrs = std::mem::take(&mut state.dial_addrs);
                        let backoff = state.failure.as_ref().map_or(DIAL_BACKOFF, |f| (f.backoff * 2).min(DIAL_BACKOFF_MAX));
                        state.failure = Some(DialFailure { addrs, error: error.to_string(), until: now + backoff, backoff });
                    }
                    waiting
                };
                for (_, reply) in failed.into_iter().chain(waiting) {
                    let _ = reply.send(Err(Error::Dial(peer, error.to_string())));
                }
                self.tidy(peer);
            }
            SwarmEvent::NewListenAddr { listener_id, address } => {
                if let Some(reply) = self.listening.remove(&listener_id) {
                    let _ = reply.send(Ok(address));
                }
            }
            SwarmEvent::ListenerClosed { listener_id, reason, .. } => {
                if let Some(reply) = self.listening.remove(&listener_id) {
                    let why = reason.as_ref().err().map_or("closed".to_owned(), ToString::to_string);
                    let _ = reply.send(Err(Error::Setup(format!("listener closed: {why}"))));
                }
                if let Some(relay) = self.reservation_listeners.remove(&listener_id) {
                    self.reserved.remove(&relay);
                }
                let relay = self.reservations.iter().find(|(_, (l, _, _))| *l == listener_id).map(|(r, _)| *r);
                if let Some((_, _, reply)) = relay.and_then(|r| self.reservations.remove(&r)) {
                    let why = match reason {
                        Ok(()) => "relay listener closed".to_owned(),
                        Err(e) => e.to_string(),
                    };
                    let _ = reply.send(Err(Error::Reservation(why)));
                }
            }
            SwarmEvent::ExternalAddrConfirmed { address } => {
                self.update_relaying();
                self.emit(Event::ExternalAddrConfirmed { addr: address });
            }
            SwarmEvent::ExternalAddrExpired { .. } => self.update_relaying(),
            SwarmEvent::Behaviour(event) => self.on_behaviour_event(event),
            _ => {}
        }
    }

    fn on_behaviour_event(&mut self, event: BehaviourEvent) {
        match event {
            BehaviourEvent::RelayClient(relay::client::Event::ReservationReqAccepted { relay_peer_id, renewal, .. }) => {
                if self.reserved.insert(relay_peer_id) {
                    self.join_relays(false);
                }
                if let Some((_, addr, reply)) = self.reservations.remove(&relay_peer_id) {
                    let _ = reply.send(Ok(addr));
                }
                self.emit(Event::Reserved { relay: relay_peer_id, renewal });
            }
            #[cfg(not(target_arch = "wasm32"))]
            BehaviourEvent::Dcutr(dcutr::Event { remote_peer_id, result }) => match result {
                Ok(_) => {
                    self.punches.0 += 1;
                    let relayed = self.peers.get(&remote_peer_id).map_or(Vec::new(), PeerState::relayed);
                    if relayed.is_empty() {
                        self.emit(Event::HolePunched { peer: remote_peer_id });
                    } else {
                        self.peer(remote_peer_id).punched = true;
                        for (id, _) in relayed {
                            self.swarm.close_connection(id);
                        }
                    }
                }
                Err(e) => {
                    self.punches.1 += 1;
                    // Only relayed: not worth a mesh slot (or relay capacity) again soon.
                    self.mesh_backoff.insert(remote_peer_id, rt::Instant::now() + mesh::BACKOFF);
                    self.emit(Event::HolePunchFailed { peer: remote_peer_id, error: e.to_string() })
                }
            },
            #[cfg(not(target_arch = "wasm32"))]
            BehaviourEvent::AutonatClient(autonat::v2::client::Event { tested_addr, result, .. }) => {
                self.emit(Event::Reachability { addr: tested_addr, reachable: result.is_ok() })
            }
            BehaviourEvent::Identify(identify::Event::Received { peer_id, info, .. }) => {
                if info.protocol_version == IDENTIFY_PROTOCOL {
                    lock(&self.peer_book).seen(peer_id, info.listen_addrs.clone());
                }
                // Once per connection, while we look for mesh peers: ask whom it knows.
                if self.mesh_peers > 0 && !self.peers.get(&peer_id).is_some_and(|p| p.identified) {
                    if info.protocols.contains(&mesh::PEX2_PROTOCOL) {
                        self.swarm.behaviour_mut().pex2.send_request(&peer_id, ());
                    } else if info.protocols.contains(&mesh::PEX_PROTOCOL) {
                        self.swarm.behaviour_mut().pex.send_request(&peer_id, ());
                    }
                }
                // DHT servers advertise the protocol; they go in our routing table.
                if info.protocols.contains(&discovery::KAD_PROTOCOL)
                    && let Some(kad) = self.swarm.behaviour_mut().kad.as_mut()
                {
                    // Replace, not add: hosts can have a hundred-odd addresses, and every reply
                    // naming this peer carries them all.
                    kad.remove_peer(&peer_id);
                    let mut addrs = info.listen_addrs;
                    // Never relay circuits or onion addresses: every query would dial them, and
                    // replies would hand them on, through relays (or Tor) for every lookup.
                    addrs.retain(|a| !a.iter().any(|p| matches!(p, Protocol::P2pCircuit | Protocol::Onion3(_))));
                    addrs.sort_by_key(discovery::rank);
                    for addr in addrs.into_iter().take(discovery::DHT_PEER_ADDRS) {
                        kad.add_address(&peer_id, addr);
                    }
                    self.dht_known = true;
                }
                // Someone to tell: don't wait for the next round.
                self.publish_record();
                let state = self.peer(peer_id);
                state.identified = true;
                for reply in std::mem::take(&mut state.identify_waiters) {
                    let _ = reply.send(());
                }
            }
            BehaviourEvent::Metering(event) => self.on_metering_event(event),
            BehaviourEvent::TopicRelay(event) => self.on_topic_relay_event(event),
            BehaviourEvent::Pex(event) => self.on_pex_event(event),
            BehaviourEvent::Pex2(event) => self.on_pex2_event(event),
            BehaviourEvent::RelayExchange(event) => self.on_relay_exchange_event(event),
            BehaviourEvent::TrustExchange(event) => self.on_trust_exchange_event(event),
            BehaviourEvent::Gossipsub(gossipsub::Event::Message { propagation_source, message, .. }) => {
                self.charge_for_carrying(propagation_source, &message);
                if message.topic == discovery::topic().hash() {
                    self.on_peer_record(&message.data);
                } else if message.topic == announce::topic().hash() {
                    self.on_announcement(propagation_source, &message.data);
                } else if message.topic == wot::flags_topic().hash() {
                    lock(&self.wot).hear_flag(&message.data);
                } else if let Some((topic, subs)) = self.app_topics.get_mut(&message.topic) {
                    let heard = TopicMessage { topic: topic.clone(), source: message.source, data: message.data.clone() };
                    // A full queue drops the message; a closed one is a subscription on its way out.
                    subs.retain(|(_, tx)| !matches!(tx.try_send(heard.clone()), Err(mpsc::error::TrySendError::Closed(_))));
                }
                #[cfg(feature = "nodetrust")]
                if message.topic == nodetrust::discovery::topic().hash()
                    && let (Some(peer), Some(addrs)) = (message.source, nodetrust::discovery::decode(&message.data))
                {
                    for addr in addrs {
                        self.swarm.add_peer_address(peer, addr);
                    }
                }
            }
            // A newcomer: tell it about us now rather than at the next round, or as soon as the
            // throttle allows (see `newcomers`).
            BehaviourEvent::Gossipsub(gossipsub::Event::Subscribed { topic, .. }) => {
                if topic == discovery::topic().hash() {
                    self.newcomers.0 = true;
                } else if topic == announce::topic().hash() {
                    self.newcomers.1 = true;
                }
                self.greet_newcomers();
            }
            #[cfg(not(target_arch = "wasm32"))]
            BehaviourEvent::Upnp(event) => match event {
                upnp::Event::NewExternalAddr { external_addr, .. } => {
                    tracing::info!(addr = %external_addr, "UPnP: the router forwards a port to us");
                }
                upnp::Event::ExpiredExternalAddr { external_addr, .. } => {
                    tracing::info!(addr = %external_addr, "UPnP: port mapping expired");
                }
                upnp::Event::GatewayNotFound => tracing::debug!("UPnP: no gateway found"),
                upnp::Event::NonRoutableGateway => tracing::debug!("UPnP: the gateway is behind another NAT"),
            },
            #[cfg(not(target_arch = "wasm32"))]
            BehaviourEvent::Mdns(mdns::Event::Discovered(found)) => {
                let us = *self.swarm.local_peer_id();
                for (peer, addr) in found.into_iter().filter(|(p, _)| *p != us) {
                    self.swarm.add_peer_address(peer, addr.clone());
                    let addrs = self.lan.entry(peer).or_default();
                    if !addrs.contains(&addr) {
                        addrs.push(addr);
                    }
                }
                self.grow_mesh();
            }
            #[cfg(not(target_arch = "wasm32"))]
            BehaviourEvent::Mdns(mdns::Event::Expired(gone)) => {
                for (peer, addr) in gone {
                    if let Some(addrs) = self.lan.get_mut(&peer) {
                        addrs.retain(|a| *a != addr);
                        if addrs.is_empty() {
                            self.lan.remove(&peer);
                        }
                    }
                }
            }
            BehaviourEvent::Kad(event) => self.on_kad_event(event),
            BehaviourEvent::RelayServer(event) => {
                tracing::debug!(?event, "relay server");
                use relay::Event as R;
                let (up, peers) = match event {
                    R::ReservationReqAccepted { src_peer_id, renewed: false, .. } => (true, vec![src_peer_id]),
                    R::ReservationClosed { src_peer_id } | R::ReservationTimedOut { src_peer_id } => (false, vec![src_peer_id]),
                    R::CircuitReqAccepted { src_peer_id, dst_peer_id } => (true, vec![src_peer_id, dst_peer_id]),
                    R::CircuitClosed { src_peer_id, dst_peer_id, .. } => (false, vec![src_peer_id, dst_peer_id]),
                    _ => (true, vec![]),
                };
                let load = &mut self.relay_load;
                match &event {
                    R::ReservationReqAccepted { renewed: false, .. } => load.reservations += 1,
                    R::ReservationClosed { .. } | R::ReservationTimedOut { .. } => load.reservations = load.reservations.saturating_sub(1),
                    R::CircuitReqAccepted { .. } => load.circuits += 1,
                    R::CircuitClosed { .. } => load.circuits = load.circuits.saturating_sub(1),
                    _ => {}
                }
                self.check_load();
                for peer in peers {
                    let n = self.relaying_for.entry(peer).or_default();
                    *n = if up { *n + 1 } else { n.saturating_sub(1) };
                    if *n == 0 {
                        self.relaying_for.remove(&peer);
                    }
                }
            }
            BehaviourEvent::Ping(ping::Event { peer, connection, result: Ok(rtt) }) => {
                if let Some(c) = self.peers.get_mut(&peer).and_then(|p| p.connections.get_mut(&connection)) {
                    c.ping_failures = 0;
                    c.info.rtt_ms = Some(rtt.as_millis() as u64);
                }
            }
            // libp2p keeps a connection whose pings fail. One that has gone quiet without closing
            // (a peer gone over Tor, a path silently dropped) would hold its streams forever: closed,
            // its channels stall and resume elsewhere.
            BehaviourEvent::Ping(ping::Event { peer, connection, result: Err(e) }) => {
                let Some(state) = self.peers.get_mut(&peer) else { return };
                let Some(c) = state.connections.get_mut(&connection) else { return };
                c.ping_failures += 1;
                if c.ping_failures >= DEAD_AFTER_PINGS {
                    tracing::debug!(%peer, error = %e, "closing a connection that stopped answering pings");
                    // Closing waits for the muxer to flush, which a dead path (a Tor stream gone
                    // quiet, full socket buffers) never lets happen: until `ConnectionClosed`, if
                    // ever, the connection counts as gone, its channels stall and new streams and
                    // dials go elsewhere.
                    state.connections.remove(&connection);
                    self.swarm.close_connection(connection);
                    let _ = self.closed.send((peer, connection));
                    self.update_route(peer);
                    self.tidy(peer);
                }
            }
            _ => {}
        }
    }
}

impl EventLoop {
    /// Every peer we know an address of: LAN, peer records, announced relays, PEX, the
    /// PeerBook and the DHT's routing table. The same peer can appear more than once.
    fn known_peers(&mut self) -> Vec<mesh::Candidate> {
        let candidate = |peer: PeerId, addrs: Vec<Multiaddr>, lan: bool| mesh::Candidate { peer, addrs, lan };
        let mut candidates: Vec<mesh::Candidate> = Vec::new();
        candidates.extend(self.lan.iter().map(|(p, a)| candidate(*p, a.clone(), true)));
        candidates.extend(self.peer_records.iter().filter(|(_, r)| r.fresh()).map(|(p, r)| candidate(*p, r.addrs.clone(), false)));
        candidates.extend(self.announced.iter().map(|(p, a)| candidate(*p, a.addrs.clone(), false)));
        candidates.extend(self.pex.iter().map(|(p, a)| candidate(*p, a.clone(), false)));
        candidates.extend(lock(&self.peer_book).peers.iter().map(|(p, k)| candidate(*p, k.addrs.clone(), false)));
        if let Some(kad) = self.swarm.behaviour_mut().kad.as_mut() {
            for bucket in kad.kbuckets() {
                for entry in bucket.iter() {
                    candidates.push(candidate(*entry.node.key.preimage(), entry.node.value.iter().cloned().collect(), false));
                }
            }
        }
        candidates
    }

    /// Dials a few more peers while we're directly connected to fewer than `mesh_peers`.
    fn grow_mesh(&mut self) {
        let now = rt::Instant::now();
        self.mesh_backoff.retain(|_, until| *until > now);
        self.mesh_dialing.retain(|_, since| now.duration_since(*since) < Duration::from_secs(60));
        let direct: HashSet<PeerId> = self
            .peers
            .iter()
            .filter(|(_, p)| p.connections.values().any(|c| !matches!(c.info.kind, ConnectionKind::Relayed { .. })))
            .map(|(peer, _)| *peer)
            .collect();
        let budget = self
            .mesh_peers
            .saturating_sub(direct.len())
            .min(mesh::DIALS_AT_ONCE.saturating_sub(self.mesh_dialing.len()));
        if budget == 0 {
            return;
        }
        let us = *self.swarm.local_peer_id();
        let skip: HashSet<PeerId> = self
            .swarm
            .connected_peers()
            .chain(self.mesh_dialing.keys())
            .chain(self.mesh_backoff.keys())
            .copied()
            .chain([us])
            .collect();
        let candidates = self.known_peers();
        for (peer, addrs) in mesh::pick(candidates, |p| skip.contains(p), budget, random_u64()) {
            let opts = DialOpts::peer_id(peer).addresses(discovery::dial_addrs(addrs)).condition(PeerCondition::DisconnectedAndNotDialing).build();
            match self.swarm.dial(opts) {
                Ok(()) => {
                    tracing::debug!(%peer, "dialling for the mesh");
                    self.mesh_dialing.insert(peer, now);
                }
                Err(e) => tracing::debug!(%peer, error = %e, "not dialling for the mesh"),
            }
        }
    }

    fn on_trust_exchange_event(&mut self, event: request_response::Event<serde_bytes::ByteBuf, Vec<serde_bytes::ByteBuf>>) {
        use request_response::{Event as RrEvent, Message};
        match event {
            RrEvent::Message { peer, message: Message::Request { request, channel, .. }, .. } => {
                let answer = lock(&self.wot).answer(peer, &request).into_iter().map(serde_bytes::ByteBuf::from).collect();
                let _ = self.swarm.behaviour_mut().trust_exchange.send_response(channel, answer);
            }
            RrEvent::Message { peer, message: Message::Response { response, .. }, .. } => {
                tracing::debug!(%peer, edges = response.len(), "trust exchange");
                let answer: Vec<Vec<u8>> = response.into_iter().map(serde_bytes::ByteBuf::into_vec).collect();
                lock(&self.wot).learn(peer, &answer);
            }
            RrEvent::OutboundFailure { peer, error, .. } => tracing::debug!(%peer, %error, "trust exchange failed"),
            RrEvent::InboundFailure { peer, error, .. } => tracing::debug!(%peer, %error, "trust exchange request failed"),
            RrEvent::ResponseSent { .. } => {}
        }
    }

    fn on_relay_exchange_event(&mut self, event: request_response::Event<(), Vec<serde_bytes::ByteBuf>>) {
        use request_response::{Event as RrEvent, Message};
        match event {
            RrEvent::Message { message: Message::Request { channel, .. }, .. } => {
                self.announced.retain(|_, a| announce::fresh(a.seq));
                let heard = self.announced.values().map(|a| a.signed.clone()).filter(|s| !s.is_empty());
                let own = self.own_announcement.clone().filter(|s| announce::decode(s).is_ok());
                let answer = own.into_iter().chain(heard).take(announce::EXCHANGE_MAX).map(serde_bytes::ByteBuf::from).collect();
                let _ = self.swarm.behaviour_mut().relay_exchange.send_response(channel, answer);
            }
            RrEvent::Message { peer, message: Message::Response { response, .. }, .. } => {
                tracing::debug!(%peer, relays = response.len(), "relay exchange");
                for signed in response.into_iter().take(announce::EXCHANGE_MAX) {
                    self.on_announcement(peer, &signed);
                }
            }
            RrEvent::OutboundFailure { peer, error, .. } => tracing::debug!(%peer, %error, "relay exchange failed"),
            RrEvent::InboundFailure { peer, error, .. } => tracing::debug!(%peer, %error, "relay exchange request failed"),
            RrEvent::ResponseSent { .. } => {}
        }
    }

    fn on_pex2_event(&mut self, event: request_response::Event<(), mesh::SignedPeers>) {
        use request_response::{Event as RrEvent, Message};
        match event {
            RrEvent::Message { peer, message: Message::Request { channel, .. }, .. } => {
                let records = lock(&self.peer_book).share_signed(&peer, &self.peer_records);
                let _ = self.swarm.behaviour_mut().pex2.send_response(channel, records);
            }
            RrEvent::Message { peer, message: Message::Response { response, .. }, .. } => {
                tracing::debug!(%peer, peers = response.len(), "peer exchange (signed)");
                // Each is checked like a flooded record: signed by its peer, fresh, newest wins; at
                // most a few per subnet.
                let mut per_group = mesh::GroupCount::default();
                for signed in response.into_iter().take(mesh::PEX_PEERS) {
                    if discovery::verify(&signed).is_ok_and(|(_, record)| per_group.admit(&record.addrs)) {
                        self.on_peer_record(&signed);
                    }
                }
            }
            RrEvent::OutboundFailure { peer, error, .. } => tracing::debug!(%peer, %error, "peer exchange failed"),
            RrEvent::InboundFailure { peer, error, .. } => tracing::debug!(%peer, %error, "peer exchange request failed"),
            RrEvent::ResponseSent { .. } => {}
        }
    }

    fn on_pex_event(&mut self, event: request_response::Event<(), mesh::Peers>) {
        use request_response::{Event as RrEvent, Message};
        match event {
            RrEvent::Message { peer, message: Message::Request { channel, .. }, .. } => {
                let peers = lock(&self.peer_book).share(&peer);
                let _ = self.swarm.behaviour_mut().pex.send_response(channel, peers);
            }
            RrEvent::Message { peer, message: Message::Response { response, .. }, .. } => {
                let heard = mesh::heard(response, self.swarm.local_peer_id());
                tracing::debug!(%peer, peers = heard.len(), "peer exchange");
                self.pex.extend(heard);
                // ponytail: evicts arbitrary entries; they're only dial candidates.
                while self.pex.len() > mesh::REMEMBER {
                    let some = *self.pex.keys().next().expect("not empty");
                    self.pex.remove(&some);
                }
                self.grow_mesh();
            }
            RrEvent::OutboundFailure { peer, error, .. } => tracing::debug!(%peer, %error, "peer exchange failed"),
            RrEvent::InboundFailure { peer, error, .. } => tracing::debug!(%peer, %error, "peer exchange request failed"),
            RrEvent::ResponseSent { .. } => {}
        }
    }

    /// What we use `peer` for, as far as the node itself knows (see [`ConnectionInfo::purposes`]).
    fn purposes(&mut self, peer: &PeerId) -> Vec<String> {
        let relay = self.reserved.contains(peer)
            || self.peers.values().any(|p| p.relayed().iter().any(|(_, relay)| relay == peer));
        let relaying = self.relaying_for.contains_key(peer);
        let mesh = self.swarm.behaviour().gossipsub.all_mesh_peers().any(|p| p == peer);
        let dht = self.swarm.behaviour_mut().kad.as_mut().is_some_and(|kad| {
            kad.kbucket(*peer).is_some_and(|b| b.iter().any(|e| e.node.key.preimage() == peer))
        });
        [(relay, "relay"), (relaying, "relaying"), (mesh, "mesh"), (dht, "dht")]
            .into_iter()
            .filter(|(on, _)| *on)
            .map(|(_, name)| name.to_owned())
            .collect()
    }

    /// Relays (or stops) as our reachability allows: see [`Config::relay_only_when_reachable`].
    /// A DHT server only with a confirmed address that isn't a relay circuit or an onion address.
    /// libp2p's automatic mode also counts a reservation's circuit address, which made every node
    /// behind NAT a server: everyone's queries then dialled it through relay circuits (browsers'
    /// among them, spending the circuit allowance their calls need). Every node has an onion
    /// address, so counting those would do the same over Tor. Clients still query and store.
    fn update_dht_mode(&mut self) {
        let direct = |a: &Multiaddr| !a.iter().any(|p| matches!(p, Protocol::P2pCircuit | Protocol::Onion3(_)));
        let server = self.swarm.external_addresses().any(direct);
        if let Some(kad) = self.swarm.behaviour_mut().kad.as_mut() {
            kad.set_mode(Some(if server { kad::Mode::Server } else { kad::Mode::Client }));
        }
    }

    fn update_relaying(&mut self) {
        self.update_dht_mode();
        let Some((_, only_when_reachable)) = &self.relay else { return };
        let now = !only_when_reachable || self.swarm.external_addresses().any(discovery::publicly_reachable);
        let before = self.metering.relaying.swap(now, Ordering::Relaxed);
        if now != before {
            if now {
                tracing::info!("relaying for other peers: we're publicly reachable");
                self.announce();
            } else {
                tracing::info!("not relaying any more: no confirmed public address");
            }
        }
    }

    /// Floods our addresses and limits on the relay topic, if we relay and know a public address.
    /// Tells nodetrust peers (browsers among them) where our `/tls/ws` listener is.
    #[cfg(feature = "nodetrust")]
    fn announce_trusted(&mut self) {
        if !self.trusted.is_empty() {
            self.publish(nodetrust::discovery::topic(), nodetrust::discovery::encode(&self.trusted));
        }
    }

    fn announce(&mut self) {
        if !self.metering.relaying.load(Ordering::Relaxed) {
            return;
        }
        let Some((limits, _)) = &self.relay else { return };
        if self.swarm.connected_peers().next().is_none() {
            return; // nobody to tell; don't spend the newcomer throttle on it
        }
        let addrs: Vec<Multiaddr> = self.swarm.external_addresses().cloned().collect();
        let Some(bytes) = announce::encode(&self.metering.keypair, addrs, limits, self.relay_load.level, self.relay_family.as_ref()) else {
            tracing::debug!("not announcing: no external address yet");
            return;
        };
        tracing::debug!("announcing ourselves as a relay");
        self.own_announcement = Some(bytes.clone());
        self.publish(announce::topic(), bytes);
        self.last_announced = Some(rt::Instant::now());
    }

    fn publish(&mut self, topic: gossipsub::IdentTopic, bytes: Vec<u8>) {
        match self.swarm.behaviour_mut().gossipsub.publish(topic, bytes) {
            Ok(_) | Err(gossipsub::PublishError::NoPeersSubscribedToTopic) => {}
            Err(e) => tracing::debug!(error = %e, "publishing failed"),
        }
    }

    fn on_announcement(&mut self, from: PeerId, data: &[u8]) {
        let (relay, announcement) = match announce::decode(data) {
            Ok(decoded) => decoded,
            Err(why) => {
                tracing::debug!(%from, %why, "ignoring relay announcement");
                return;
            }
        };
        if relay == *self.swarm.local_peer_id() {
            return;
        }
        let changed = match self.announced.get(&relay) {
            // Two different limits signed for the same moment: provable, and flagged for everyone.
            Some(known) if known.seq == announcement.seq && known.limits != announcement.limits => {
                tracing::warn!(%relay, "relay signed contradicting announcements; flagging it");
                let proof = vec![known.signed.clone(), announcement.signed.clone()];
                let flag = lock(&self.wot).own_flag(relay, Some(wot::FlagKind::Contradiction), 0.0, 0.0, proof);
                if let Some(flag) = flag {
                    lock(&self.wot).hear_flag(&flag); // counts for us too
                    self.publish(wot::flags_topic(), flag);
                }
                return;
            }
            Some(known) if known.seq >= announcement.seq => return, // a replay or reordering
            Some(known) => {
                known.addrs != announcement.addrs
                    || known.limits != announcement.limits
                    || known.load != announcement.load
                    || known.family != announcement.family
            }
            None => true,
        };
        let info = announced_relay(relay, &announcement);
        self.announced.insert(relay, announcement);
        if changed {
            self.emit(Event::RelayAnnounced(Box::new(info)));
        }
    }

    fn on_metering_event(&mut self, event: request_response::Event<metering::Request, metering::Response>) {
        use request_response::{Event as RrEvent, Message};
        match event {
            RrEvent::Message { peer, message: Message::Request { request, channel, .. }, .. } => {
                let us = *self.swarm.local_peer_id();
                let response = self.metering.answer(us, peer, request);
                if matches!(response, metering::Response::Credited { .. }) {
                    self.unblock_paid();
                }
                if let metering::Response::Rejected(why) = &response {
                    tracing::info!(%peer, %why, "rejected metering request");
                }
                let _ = self.swarm.behaviour_mut().metering.send_response(channel, response);
            }
            RrEvent::Message { peer, message: Message::Response { request_id, response }, .. } => {
                match self.metering.requests.remove(&request_id) {
                    Some(reply) => {
                        let _ = reply.send(Ok(response));
                    }
                    // A periodic receipt; nobody waits for it, but a rejection is worth knowing.
                    None => {
                        if let metering::Response::Rejected(why) = response {
                            tracing::warn!(%peer, %why, "relay rejected our receipt");
                        }
                    }
                }
            }
            RrEvent::OutboundFailure { peer, request_id, error, .. } => match self.metering.requests.remove(&request_id) {
                Some(reply) => {
                    let _ = reply.send(Err(Error::Metering(format!("request to {peer} failed: {error}"))));
                }
                None => tracing::debug!(%peer, %error, "sending a receipt failed"),
            },
            RrEvent::InboundFailure { peer, error, .. } => tracing::debug!(%peer, %error, "metering request from peer failed"),
            RrEvent::ResponseSent { .. } => {}
        }
    }
}

/// Topic relaying (see `topicrelay`).
impl EventLoop {
    /// As a relay: charges `source` for a message on an app topic we carry but don't use (gossipsub
    /// has forwarded it to our mesh peers). A peer a whole allowance past its credit is ignored by
    /// gossipsub until it pays (see `unblock_paid`).
    fn charge_for_carrying(&mut self, source: PeerId, message: &gossipsub::Message) {
        let topic = &message.topic;
        // Our own topics we use, and other relays' messages were charged where they entered.
        if !self.carried.carries(topic) || self.app_topics.contains_key(topic) || self.announced.contains_key(&source) {
            return;
        }
        let Some(terms) = &self.metering.terms else { return };
        let forwarded = self.swarm.behaviour().gossipsub.mesh_peers(topic).filter(|p| **p != source && Some(**p) != message.source).count();
        let mut ledger = lock(&self.metering.ledger);
        ledger.record_relayed(source, topicrelay::charge(message.data.len(), forwarded));
        if !ledger.may_keep_relaying(&source, terms) && self.topic_blocked.insert(source) {
            drop(ledger);
            tracing::debug!(%source, "ignoring the peer's gossip until it pays for carrying its topics");
            self.swarm.behaviour_mut().gossipsub.blacklist_peer(&source);
        }
    }

    /// Lets peers we ignored for their topic debt back in once they have paid.
    fn unblock_paid(&mut self) {
        let Some(terms) = &self.metering.terms else { return };
        let ledger = lock(&self.metering.ledger);
        let paid: Vec<PeerId> = self.topic_blocked.iter().filter(|p| ledger.may_relay_for(p, terms)).copied().collect();
        drop(ledger);
        for peer in paid {
            self.topic_blocked.remove(&peer);
            self.swarm.behaviour_mut().gossipsub.remove_blacklisted_peer(&peer);
        }
    }

    /// Tells the relays we hold reservations on which app topics to carry for us: those that
    /// haven't heard our current ones, or all of them (`again`, every `REJOIN`).
    fn join_relays(&mut self, again: bool) {
        let mut topics: Vec<String> = self.app_topics.values().map(|(name, _)| name.clone()).collect();
        topics.sort();
        topics.truncate(topicrelay::MAX_TOPICS_PER_PEER);
        for relay in self.reserved.clone() {
            let told = self.joined.get(&relay);
            if told.is_none_or(Vec::is_empty) && topics.is_empty() || !again && told == Some(&topics) {
                continue;
            }
            self.swarm.behaviour_mut().topic_relay.send_request(&relay, topicrelay::Join { topics: topics.clone() });
            self.joined.insert(relay, topics.clone());
        }
    }

    /// Subscribes to topics we now carry and unsubscribes from those nobody wants any more.
    fn apply_carried(&mut self, change: topicrelay::Change) {
        let fresh = !change.added.is_empty();
        for (_, name) in &change.added {
            let topic = app_topic(name).expect("checked on join");
            self.swarm.behaviour_mut().gossipsub.subscribe(&topic).expect("subscribing to a valid topic");
        }
        for (hash, name) in change.removed {
            if !self.app_topics.contains_key(&hash) {
                self.swarm.behaviour_mut().gossipsub.unsubscribe(&app_topic(&name).expect("checked on join"));
            }
            if self.providing.remove(&hash)
                && let Some(kad) = self.swarm.behaviour_mut().kad.as_mut()
            {
                kad.stop_providing(&topicrelay::provider_key(&name));
            }
        }
        if fresh {
            self.provide_topics(false);
        }
    }

    /// As a relay: provides our app topics (carried and our own) in the DHT and looks for other
    /// relays providing them, so the topic's relays connect. `again`: also topics provided before.
    fn provide_topics(&mut self, again: bool) {
        if !self.metering.relaying.load(Ordering::Relaxed) {
            return;
        }
        let topics: Vec<(gossipsub::TopicHash, String)> = self
            .carried
            .topics()
            .map(|(h, n)| (h.clone(), n.to_owned()))
            .chain(self.app_topics.iter().map(|(h, (n, _))| (h.clone(), n.clone())))
            .filter(|(h, _)| again || !self.providing.contains(h))
            .collect();
        let Some(kad) = self.swarm.behaviour_mut().kad.as_mut() else { return };
        for (hash, name) in topics {
            let key = topicrelay::provider_key(&name);
            if let Err(e) = kad.start_providing(key.clone()) {
                tracing::debug!(error = %e, topic = %name, "providing a topic failed");
            }
            kad.get_providers(key);
            tracing::debug!(topic = %name, "providing a topic, looking for other relays carrying it");
            self.providing.insert(hash);
        }
    }

    /// Looks for more relays carrying our topics while a topic has fewer than `LINKS` of them
    /// (a relay that looked first finds the others here, once they have provided it too).
    fn find_topic_relays(&mut self) {
        if !self.metering.relaying.load(Ordering::Relaxed) {
            return;
        }
        let gossipsub = &self.swarm.behaviour().gossipsub;
        let short: Vec<String> = self
            .carried
            .topics()
            .map(|(h, n)| (h.clone(), n.to_owned()))
            .chain(self.app_topics.iter().map(|(h, (n, _))| (h.clone(), n.clone())))
            .filter(|(hash, _)| {
                let relays = gossipsub.all_peers().filter(|(p, topics)| topics.contains(&hash) && self.announced.contains_key(p)).count();
                relays < topicrelay::LINKS
            })
            .map(|(_, name)| name)
            .collect();
        let Some(kad) = self.swarm.behaviour_mut().kad.as_mut() else { return };
        for name in short {
            kad.get_providers(topicrelay::provider_key(&name));
        }
    }

    /// Other relays providing a topic: connect to a few, so the topic crosses between relays.
    fn on_topic_providers(&mut self, providers: HashSet<PeerId>) {
        let us = *self.swarm.local_peer_id();
        let unconnected: Vec<PeerId> = providers.into_iter().filter(|p| *p != us && !self.is_live(*p)).take(topicrelay::LINKS).collect();
        if !unconnected.is_empty() {
            tracing::debug!(?unconnected, "dialling relays that carry a topic of ours");
        }
        for peer in unconnected {
            let _ = self.swarm.dial(DialOpts::peer_id(peer).condition(PeerCondition::DisconnectedAndNotDialing).build());
        }
    }

    fn on_topic_relay_event(&mut self, event: request_response::Event<topicrelay::Join, topicrelay::Joined>) {
        use request_response::{Event as RrEvent, Message};
        use topicrelay::Joined;
        match event {
            RrEvent::Message { peer, message: Message::Request { request, channel, .. }, .. } => {
                let answer = match self.metering.terms.clone() {
                    Some(terms) if self.metering.relaying.load(Ordering::Relaxed) => {
                        tracing::debug!(%peer, topics = ?request.topics, "a peer asks us to carry topics");
                        match self.carried.join(peer, &request.topics, rt::Instant::now()) {
                            Ok(change) => {
                                self.apply_carried(change);
                                let ledger = lock(&self.metering.ledger);
                                if ledger.may_relay_for(&peer, &terms) {
                                    Joined::Joined
                                } else {
                                    Joined::Pay { owed: u64::try_from(-ledger.balance(&peer)).unwrap_or(0) }
                                }
                            }
                            Err(why) => Joined::Refused(why),
                        }
                    }
                    _ => Joined::Refused("not a relay".into()),
                };
                let _ = self.swarm.behaviour_mut().topic_relay.send_response(channel, answer);
            }
            RrEvent::Message { peer, message: Message::Response { response, .. }, .. } => match response {
                Joined::Joined => {}
                Joined::Pay { owed } => {
                    if let Some(pay) = &self.topic_pay {
                        let _ = pay.send((peer, owed));
                    }
                }
                Joined::Refused(why) => tracing::debug!(%peer, %why, "relay won't carry our topics"),
            },
            RrEvent::OutboundFailure { peer, error, .. } => {
                tracing::debug!(%peer, %error, "asking a relay to carry our topics failed");
                self.joined.remove(&peer); // tell it again next time
            }
            RrEvent::InboundFailure { .. } | RrEvent::ResponseSent { .. } => {}
        }
    }
}

/// Buys credit from relays that asked us to pay for carrying our topics, one relay at a time.
async fn pay_for_topics(node: WeakNode, mut asks: mpsc::UnboundedReceiver<(PeerId, u64)>) {
    while let Some((relay, owed)) = asks.recv().await {
        let Some(live) = node.upgrade() else { return };
        if !lock(&live.payments).insert(relay) {
            continue; // already paying it (for a circuit or a stream)
        }
        drop(live);
        let node = node.clone();
        rt::spawn(async move {
            match buy_credit(&node, relay, owed.max(1024 * 1024)).await {
                Ok(bytes) => tracing::debug!(%relay, bytes, "paid a relay for carrying our topics"),
                Err(Error::Shutdown) => {}
                Err(e) => tracing::warn!(%relay, error = %e, "paying a relay for carrying our topics failed"),
            }
            if let Some(node) = node.upgrade() {
                lock(&node.payments).remove(&relay);
            }
        });
    }
}

/// Discovery: publishing our peer record and resolving others' (see `discovery`).
impl EventLoop {
    /// Listen and confirmed external addresses, each ending in our id.
    fn our_addrs(&self) -> (Vec<Multiaddr>, Vec<Multiaddr>) {
        let id = *self.swarm.local_peer_id();
        // Relay circuit listen addresses already end in our id.
        let with_id = |a: &Multiaddr| match a.iter().last() {
            Some(Protocol::P2p(p)) if p == id => a.clone(),
            _ => a.clone().with(Protocol::P2p(id)),
        };
        (self.swarm.listeners().map(with_id).collect(), self.swarm.external_addresses().map(with_id).collect())
    }

    fn record_addrs(&self) -> Vec<Multiaddr> {
        let (listen, external) = self.our_addrs();
        discovery::record_addrs(external.into_iter().chain(listen).collect())
    }

    /// Publishes our record when our addresses changed or it's due, once there's anyone to tell.
    fn publish_record(&mut self) {
        let addrs = self.record_addrs();
        let due = match &self.published {
            None => true,
            Some((last, at)) => *last != addrs || at.elapsed() >= discovery::REPUBLISH,
        };
        // A put that found no DHT server is retried once we know one.
        let dht_pending = !self.dht_stored && self.dht_known;
        if !(due || dht_pending) || addrs.is_empty() || self.swarm.connected_peers().next().is_none() {
            return;
        }
        let signed = discovery::sign(&self.metering.keypair, &addrs);
        if due {
            self.publish(discovery::topic(), signed.clone());
            self.last_flooded = Some(rt::Instant::now());
            self.published = Some((addrs, rt::Instant::now()));
            self.dht_stored = false;
        }
        let us = *self.swarm.local_peer_id();
        if self.dht_known
            && let Some(kad) = self.swarm.behaviour_mut().kad.as_mut()
            && let Err(e) = kad.put_record(kad::Record::new(discovery::kad_key(&us), signed), kad::Quorum::One)
        {
            tracing::warn!(error = %e, "storing our peer record failed");
        }
    }

    /// Floods our record and relay announcement for peers that subscribed since, each at most
    /// every MIN_GAP: every message floods the whole network.
    fn greet_newcomers(&mut self) {
        if self.newcomers.0 && self.last_flooded.is_none_or(|t| t.elapsed() >= discovery::MIN_GAP) {
            self.newcomers.0 = false;
            self.flood_record();
        }
        if self.newcomers.1 && self.last_announced.is_none_or(|t| t.elapsed() >= announce::MIN_GAP) {
            self.newcomers.1 = false;
            self.announce();
        }
    }

    /// Floods our current record again, e.g. for a newcomer.
    fn flood_record(&mut self) {
        let addrs = self.record_addrs();
        if !addrs.is_empty() {
            let signed = discovery::sign(&self.metering.keypair, &addrs);
            self.publish(discovery::topic(), signed);
            self.last_flooded = Some(rt::Instant::now());
        }
    }

    fn on_peer_record(&mut self, bytes: &[u8]) {
        match discovery::verify(bytes) {
            Ok((peer, record)) if peer != *self.swarm.local_peer_id() && record.fresh() => {
                if self.peer_records.get(&peer).is_none_or(|known| known.seq < record.seq) {
                    let new = self.peer_records.insert(peer, record).is_none();
                    if new {
                        self.grow_mesh();
                    }
                }
            }
            Ok(_) => {}
            Err(why) => tracing::debug!(%why, "ignoring a peer record"),
        }
        self.peer_records.retain(|_, r| r.fresh());
    }

    fn on_kad_event(&mut self, event: kad::Event) {
        use kad::store::RecordStore;
        match event {
            kad::Event::InboundRequest { request: kad::InboundRequest::PutRecord { record: Some(record), source, .. } } => {
                let Some(kad) = self.swarm.behaviour_mut().kad.as_mut() else { return };
                let stored = kad.store_mut().get(&record.key).map(|r| r.into_owned());
                if discovery::acceptable(&record, stored.as_ref()) {
                    if let Err(e) = kad.store_mut().put(record) {
                        tracing::debug!(error = %e, "DHT store full");
                    }
                } else {
                    tracing::debug!(%source, "refusing a DHT record not signed by its peer, or stale");
                }
            }
            // Records are filtered (see `StoreInserts::FilterBoth`): providers only for app topics.
            kad::Event::InboundRequest { request: kad::InboundRequest::AddProvider { record: Some(record) } } => {
                let us = *self.swarm.local_peer_id();
                let Some(kad) = self.swarm.behaviour_mut().kad.as_mut() else { return };
                if topicrelay::is_provider_key(&record.key) && record.provider != us {
                    if let Err(e) = kad.store_mut().add_provider(record) {
                        tracing::debug!(error = %e, "DHT provider store full");
                    }
                }
            }
            kad::Event::OutboundQueryProgressed { result: kad::QueryResult::GetProviders(Ok(kad::GetProvidersOk::FoundProviders { providers, .. })), .. } => {
                self.on_topic_providers(providers);
            }
            kad::Event::OutboundQueryProgressed { result: kad::QueryResult::PutRecord(result), .. } => match result {
                Ok(_) => self.dht_stored = true,
                Err(e) => tracing::debug!(error = %e, "publishing our peer record to the DHT failed"),
            },
            kad::Event::OutboundQueryProgressed { id, result: kad::QueryResult::GetRecord(result), step, .. } => {
                let found = match result {
                    Ok(kad::GetRecordOk::FoundRecord(found)) => discovery::verify(&found.record.value).ok(),
                    _ => None,
                };
                let wanted = self.resolving.get(&id).map(|(peer, _)| *peer);
                match found {
                    Some((peer, record)) if Some(peer) == wanted && record.fresh() => {
                        let (_, reply) = self.resolving.remove(&id).expect("checked above");
                        tracing::debug!(%peer, "resolved through the DHT");
                        let _ = reply.send(record.addrs.clone());
                        self.peer_records.insert(peer, record);
                        if let Some(mut query) = self.swarm.behaviour_mut().kad.as_mut().and_then(|k| k.query_mut(&id)) {
                            query.finish();
                        }
                    }
                    _ if step.last => {
                        if let Some((_, reply)) = self.resolving.remove(&id) {
                            let _ = reply.send(Vec::new());
                        }
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }
}

impl Node {
    /// This node's hint: its addresses, signed, as an opaque string. Apps publish it wherever
    /// their peers look and pass it to [`Node::connect`]. It changes when our addresses do.
    pub async fn hint(&self) -> Result<String> {
        self.hint_with(TorPolicy::Auto).await
    }

    /// [`Node::hint`] with only the addresses `policy` allows: without onion addresses for
    /// [`TorPolicy::Never`], only them for [`TorPolicy::Only`].
    pub async fn hint_with(&self, policy: TorPolicy) -> Result<String> {
        let (reply, rx) = oneshot::channel();
        self.command(Command::Hint { policy, reply }).await?;
        rx.await.map_err(|_| Error::Shutdown)
    }

    /// `peer`'s addresses from its flooded record or the DHT; empty if nobody knows them.
    pub async fn resolve(&self, peer: PeerId) -> Result<Vec<Multiaddr>> {
        let (reply, rx) = oneshot::channel();
        self.command(Command::Resolve { peer, reply }).await?;
        rx.await.map_err(|_| Error::Shutdown)
    }

    /// Connects to `peer` unless already connected: on the addresses in `hint` and the ones we
    /// know (including the DHT's routing table), then on what [`Node::resolve`] finds.
    pub async fn connect(&self, peer: PeerId, hint: Option<&str>) -> Result<()> {
        self.connect_with(peer, hint, TorPolicy::Auto).await
    }

    /// [`Node::connect`], until there's a connection `policy` allows (see [`Node::dial_with`]).
    pub async fn connect_with(&self, peer: PeerId, hint: Option<&str>, policy: TorPolicy) -> Result<()> {
        if peer == self.peer_id {
            return Err(Error::Dial(peer, "that's this node".into()));
        }
        let mut known = lock(&self.resumable).addrs.get(&peer).cloned().unwrap_or_default();
        if let Some(hint) = hint {
            let (for_peer, addrs) = decode_hint(hint)?;
            if for_peer != peer {
                return Err(Error::BadHint(format!("it's for {for_peer}, not {peer}")));
            }
            known.extend(addrs.into_iter().filter(|a| !known.contains(a)).collect::<Vec<_>>());
        }
        if policy != TorPolicy::Auto {
            let first = self.dial_with(peer, known.clone(), policy).await;
            if first.is_ok() {
                return first;
            }
            let found: Vec<Multiaddr> = self.resolve(peer).await?.into_iter().filter(|a| !known.contains(a)).collect();
            return match (found.is_empty(), known.is_empty()) {
                (true, true) => Err(Error::NotFound(peer)),
                (true, false) => first,
                (false, _) => self.dial_with(peer, found, policy).await,
            };
        }
        // Tor is the last resort after looking the peer up too: what we remember can be stale,
        // and its record names where it is now (relay circuits, typically). Taking its onion
        // address first meant channels over Tor, which apps that turned Tor off refuse.
        let (known_onion, known_clear): (Vec<_>, Vec<_>) = known.into_iter().partition(is_onion);
        let mut last = None;
        if !known_clear.is_empty() {
            match self.dial_with(peer, known_clear.clone(), policy).await {
                Ok(()) => return Ok(()),
                Err(e) => last = Some(e),
            }
        }
        let found: Vec<Multiaddr> = self.resolve(peer).await?.into_iter().filter(|a| !known_clear.contains(a) && !known_onion.contains(a)).collect();
        let (found_onion, found_clear): (Vec<_>, Vec<_>) = found.into_iter().partition(is_onion);
        if !found_clear.is_empty() {
            match self.dial_with(peer, found_clear, policy).await {
                Ok(()) => return Ok(()),
                Err(e) => last = Some(e),
            }
        }
        let onion: Vec<Multiaddr> = known_onion.into_iter().chain(found_onion).collect();
        if !onion.is_empty() {
            return self.dial_with(peer, onion, policy).await;
        }
        Err(last.unwrap_or(Error::NotFound(peer)))
    }
}

/// Asks every peer we trust for its trust edges, every [`wot::REFETCH`], connecting if need be.
async fn fetch_trust(node: WeakNode) {
    rt::sleep(Duration::from_secs(20)).await;
    loop {
        let Some(node) = node.upgrade() else { return };
        let trusted = lock(&node.wot).trusted();
        for peer in trusted {
            fetch_trust_from(&node, peer).await;
        }
        drop(node);
        rt::sleep(wot::REFETCH).await;
    }
}

async fn fetch_trust_from(node: &Node, peer: PeerId) {
    match rt::timeout(Duration::from_secs(20), node.connect(peer, None)).await {
        Ok(Ok(())) => {
            let _ = node.command(Command::FetchTrust { peer }).await;
        }
        Ok(Err(e)) => tracing::debug!(%peer, error = %e, "can't reach a peer we trust for its trust edges"),
        Err(_) => tracing::debug!(%peer, "can't reach a peer we trust for its trust edges: timed out"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn start_installs_a_crypto_provider_when_the_app_links_two() {
        // This test binary links both rustls providers (ring via dev-dependencies), like spore.
        let mut config = Config::new(Keypair::generate_ed25519());
        let dir = std::env::temp_dir().join("libp2p-rtc-tests").join(config.keypair.public().to_peer_id().to_string());
        config.onion = OnionConfig { offline: true, ..OnionConfig::in_dir(dir) };
        (config.dns, config.upnp, config.mdns, config.mesh_peers) = (false, false, false, 0);
        config.listen = vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()];
        let _node = Node::start(config).await.unwrap();
        assert!(rustls::crypto::CryptoProvider::get_default().is_some());
    }

    #[test]
    fn relay_of_splits_circuit_addresses() {
        let relay = PeerId::random();
        let peer = PeerId::random();
        let relay_addr: Multiaddr = format!("/ip4/1.2.3.4/udp/4001/quic-v1/p2p/{relay}").parse().unwrap();
        let circuit = relay_addr.clone().with(Protocol::P2pCircuit).with(Protocol::P2p(peer));
        assert_eq!(relay_of(&circuit), Some((relay, relay_addr.clone())));
        assert_eq!(relay_of(&relay_addr), None);
        let no_relay_id: Multiaddr = "/ip4/1.2.3.4/tcp/1/p2p-circuit".parse().unwrap();
        assert_eq!(relay_of(&no_relay_id), None);
    }
}
