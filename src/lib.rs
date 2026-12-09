//! A WebRTC-like peer link on rust-libp2p: direct or relayed connections, hole punching (DCUtR),
//! metered relaying, and message channels. See `DESIGN.md`.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use futures::{AsyncReadExt, AsyncWriteExt, StreamExt};
use libp2p::core::ConnectedPoint;
use libp2p::multiaddr::Protocol;
use libp2p::swarm::behaviour::toggle::Toggle;
use libp2p::swarm::dial_opts::DialOpts;
use libp2p::swarm::{ConnectionId, DialError, NetworkBehaviour, SwarmEvent};
use libp2p::{autonat, core::transport::ListenerId, dcutr, identify, noise, ping, relay, tcp, yamux, Swarm};
use libp2p::{Stream, StreamProtocol};
use tokio::sync::{mpsc, oneshot};

pub use libp2p::identity::Keypair;
pub use libp2p::{Multiaddr, PeerId};

const CHANNEL_PROTOCOL: StreamProtocol = StreamProtocol::new("/libp2p-rtc/channel/1");
const IDENTIFY_PROTOCOL: &str = "/libp2p-rtc/0.1.0";
/// Largest message a channel accepts; bigger frames close the channel with an error.
pub const MAX_MESSAGE: usize = 16 * 1024 * 1024;
/// How long an accepted stream has to send its label before it's dropped.
const LABEL_TIMEOUT: Duration = Duration::from_secs(10);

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
    #[error("channel I/O: {0}")]
    Io(#[from] std::io::Error),
    #[error("the node has shut down")]
    Shutdown,
}

pub type Result<T> = std::result::Result<T, Error>;

/// Limits a relaying node enforces on circuits it carries for other peers.
#[derive(Debug, Clone)]
pub struct RelayLimits {
    pub max_circuit_bytes: u64,
    pub max_circuit_duration: Duration,
    pub max_circuits: usize,
    pub max_circuits_per_peer: usize,
    pub max_reservations: usize,
}

impl Default for RelayLimits {
    /// Sized for relaying actual traffic, unlike libp2p's hole-punch-only defaults (128 KiB, 2 min).
    fn default() -> Self {
        Self {
            max_circuit_bytes: 256 * 1024 * 1024,
            max_circuit_duration: Duration::from_secs(60 * 60),
            max_circuits: 16,
            max_circuits_per_peer: 4,
            max_reservations: 128,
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
    /// `Some` makes this node relay (and answer AutoNAT probes) for other peers.
    pub relay: Option<RelayLimits>,
    pub idle_timeout: Duration,
    /// Resolve `/dns*` multiaddrs with the system resolver. Off for IP-only setups without one.
    pub dns: bool,
}

impl Config {
    pub fn new(keypair: Keypair) -> Self {
        Self {
            keypair,
            listen: vec![
                "/ip4/0.0.0.0/udp/0/quic-v1".parse().expect("valid multiaddr"),
                "/ip4/0.0.0.0/tcp/0".parse().expect("valid multiaddr"),
            ],
            external_addrs: Vec::new(),
            relay: None,
            idle_timeout: Duration::from_secs(60),
            dns: true,
        }
    }
}

#[derive(Debug, Clone)]
pub enum Event {
    Connected { peer: PeerId, relayed: bool },
    Disconnected { peer: PeerId },
    /// DCUtR replaced a relayed connection with a direct one.
    HolePunched { peer: PeerId },
    HolePunchFailed { peer: PeerId, error: String },
    /// A relay accepted (or renewed) our reservation.
    Reserved { relay: PeerId, renewal: bool },
    /// AutoNAT tested whether `addr` is reachable from outside.
    Reachability { addr: Multiaddr, reachable: bool },
    ExternalAddrConfirmed { addr: Multiaddr },
}

#[derive(NetworkBehaviour)]
struct Behaviour {
    relay_client: relay::client::Behaviour,
    relay_server: Toggle<relay::Behaviour>,
    dcutr: dcutr::Behaviour,
    identify: identify::Behaviour,
    autonat_client: autonat::v2::client::Behaviour,
    autonat_server: Toggle<autonat::v2::server::Behaviour>,
    ping: ping::Behaviour,
    stream: libp2p_stream::Behaviour,
}

enum Command {
    Dial { peer: PeerId, addrs: Vec<Multiaddr>, reply: oneshot::Sender<Result<()>> },
    Reserve { relay_addr: Multiaddr, relay: PeerId, reply: oneshot::Sender<Result<Multiaddr>> },
    ListenAddrs { reply: oneshot::Sender<Vec<Multiaddr>> },
    AddExternalAddr(Multiaddr),
}

/// Handle to a running node. Cheap to clone; the node shuts down when every handle is dropped.
#[derive(Clone)]
pub struct Node {
    peer_id: PeerId,
    commands: mpsc::Sender<Command>,
    streams: libp2p_stream::Control,
}

impl Node {
    /// Starts the node and returns once it's listening on every `config.listen` address.
    pub async fn start(config: Config) -> Result<(Node, mpsc::UnboundedReceiver<Event>, IncomingChannels)> {
        let mut swarm = build_swarm(&config)?;
        let peer_id = *swarm.local_peer_id();

        let mut pending: HashMap<ListenerId, Multiaddr> = HashMap::new();
        for addr in config.listen {
            let id = swarm.listen_on(addr.clone()).map_err(|e| Error::Listen(addr.clone(), e.to_string()))?;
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
        for addr in config.external_addrs {
            swarm.add_external_address(addr);
        }

        let mut streams = swarm.behaviour().stream.new_control();
        let incoming = streams.accept(CHANNEL_PROTOCOL).expect("channel protocol registered once");
        let (commands, command_rx) = mpsc::channel(32);
        let (events, event_rx) = mpsc::unbounded_channel();
        tokio::spawn(EventLoop::new(swarm, command_rx, events).run());
        Ok((Node { peer_id, commands, streams }, event_rx, IncomingChannels::spawn(incoming)))
    }

    pub fn peer_id(&self) -> PeerId {
        self.peer_id
    }

    /// Addresses this node listens on (with `/p2p/<id>` appended), for publishing to peers.
    pub async fn listen_addrs(&self) -> Result<Vec<Multiaddr>> {
        let (reply, rx) = oneshot::channel();
        self.command(Command::ListenAddrs { reply }).await?;
        rx.await.map_err(|_| Error::Shutdown)
    }

    /// Declares `addr` publicly reachable, e.g. after the app learned it from a port mapping.
    /// Relays need one before they serve reservations.
    pub async fn add_external_addr(&self, addr: Multiaddr) -> Result<()> {
        self.command(Command::AddExternalAddr(addr)).await
    }

    /// Connects to `peer` over any of `addrs` (direct or `/p2p-circuit`). Resolves once connected;
    /// succeeds immediately if a connection already exists.
    pub async fn dial(&self, peer: PeerId, addrs: Vec<Multiaddr>) -> Result<()> {
        let (reply, rx) = oneshot::channel();
        self.command(Command::Dial { peer, addrs, reply }).await?;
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

    /// Opens a reliable, ordered message channel to a connected peer.
    pub async fn open_channel(&self, peer: PeerId, label: &str) -> Result<Channel> {
        let stream = self
            .streams
            .clone()
            .open_stream(peer, CHANNEL_PROTOCOL)
            .await
            .map_err(|e| Error::OpenChannel(e.to_string()))?;
        let mut channel = Channel { peer, label: label.to_owned(), stream };
        channel.send(label.as_bytes()).await?;
        Ok(channel)
    }

    async fn command(&self, command: Command) -> Result<()> {
        self.commands.send(command).await.map_err(|_| Error::Shutdown)
    }
}

fn build_swarm(config: &Config) -> Result<Swarm<Behaviour>> {
    let setup = |e: &dyn std::fmt::Display| Error::Setup(e.to_string());
    let relay_limits = config.relay.clone();
    let idle_timeout = config.idle_timeout;
    // The DNS and no-DNS builders have different types; the rest of the chain is identical.
    macro_rules! finish {
        ($builder:expr) => {
            $builder
                .with_relay_client(noise::Config::new, yamux::Config::default)
                .map_err(|e| setup(&e))?
                .with_behaviour(|key, relay_client| behaviour(key, relay_client, relay_limits.as_ref()))
                .map_err(|e| setup(&e))?
                .with_swarm_config(|c| c.with_idle_connection_timeout(idle_timeout))
                .build()
        };
    }
    let builder = libp2p::SwarmBuilder::with_existing_identity(config.keypair.clone())
        .with_tokio()
        .with_tcp(tcp::Config::default().nodelay(true), noise::Config::new, yamux::Config::default)
        .map_err(|e| setup(&e))?
        .with_quic();
    Ok(if config.dns {
        // Reads the system resolver config; fails where there is none (e.g. the Nix build sandbox).
        finish!(builder.with_dns().map_err(|e| setup(&e))?)
    } else {
        finish!(builder)
    })
}

fn behaviour(key: &Keypair, relay_client: relay::client::Behaviour, relay_limits: Option<&RelayLimits>) -> Behaviour {
    let peer_id = key.public().to_peer_id();
    Behaviour {
        relay_client,
        relay_server: relay_limits
            .map(|l| {
                relay::Behaviour::new(
                    peer_id,
                    relay::Config {
                        max_circuit_bytes: l.max_circuit_bytes,
                        max_circuit_duration: l.max_circuit_duration,
                        max_circuits: l.max_circuits,
                        max_circuits_per_peer: l.max_circuits_per_peer,
                        max_reservations: l.max_reservations,
                        ..Default::default()
                    },
                )
            })
            .into(),
        dcutr: dcutr::Behaviour::new(peer_id),
        identify: identify::Behaviour::new(identify::Config::new(IDENTIFY_PROTOCOL.into(), key.public())),
        autonat_client: autonat::v2::client::Behaviour::default(),
        autonat_server: relay_limits.map(|_| autonat::v2::server::Behaviour::default()).into(),
        ping: ping::Behaviour::default(),
        stream: libp2p_stream::Behaviour::new(),
    }
}

struct EventLoop {
    swarm: Swarm<Behaviour>,
    commands: mpsc::Receiver<Command>,
    events: mpsc::UnboundedSender<Event>,
    dials: HashMap<PeerId, Vec<oneshot::Sender<Result<()>>>>,
    reservations: HashMap<PeerId, (ListenerId, Multiaddr, oneshot::Sender<Result<Multiaddr>>)>,
    /// Relayed connections per peer, closed once DCUtR finds a direct path: libp2p-stream picks a
    /// random connection per stream, so leaving them open would keep sending through the relay.
    relayed: HashMap<PeerId, Vec<ConnectionId>>,
    /// Hole-punched peers whose relayed connections are still closing; `HolePunched` is emitted
    /// once they're gone, so channels opened after it can't land on a dying connection.
    punched: HashSet<PeerId>,
}

impl EventLoop {
    fn new(swarm: Swarm<Behaviour>, commands: mpsc::Receiver<Command>, events: mpsc::UnboundedSender<Event>) -> Self {
        Self { swarm, commands, events, dials: HashMap::new(), reservations: HashMap::new(), relayed: HashMap::new(), punched: HashSet::new() }
    }

    async fn run(mut self) {
        loop {
            tokio::select! {
                command = self.commands.recv() => match command {
                    Some(command) => self.on_command(command),
                    None => return, // every Node handle dropped
                },
                event = self.swarm.select_next_some() => self.on_swarm_event(event),
            }
        }
    }

    fn emit(&self, event: Event) {
        // The app dropping its receiver just means it doesn't want events.
        let _ = self.events.send(event);
    }

    fn on_command(&mut self, command: Command) {
        match command {
            Command::Dial { peer, addrs, reply } => {
                match self.swarm.dial(DialOpts::peer_id(peer).addresses(addrs).build()) {
                    Ok(()) => self.dials.entry(peer).or_default().push(reply),
                    Err(DialError::DialPeerConditionFalse(_)) => {
                        if self.swarm.is_connected(&peer) {
                            let _ = reply.send(Ok(()));
                        } else {
                            self.dials.entry(peer).or_default().push(reply); // a dial is already in flight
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
            Command::AddExternalAddr(addr) => self.swarm.add_external_address(addr),
            Command::ListenAddrs { reply } => {
                let id = *self.swarm.local_peer_id();
                let addrs = self.swarm.listeners().map(|a| a.clone().with(Protocol::P2p(id))).collect();
                let _ = reply.send(addrs);
            }
        }
    }

    fn on_swarm_event(&mut self, event: SwarmEvent<BehaviourEvent>) {
        match event {
            SwarmEvent::ConnectionEstablished { peer_id, connection_id, endpoint, num_established, .. } => {
                for reply in self.dials.remove(&peer_id).unwrap_or_default() {
                    let _ = reply.send(Ok(()));
                }
                let relayed = match &endpoint {
                    ConnectedPoint::Dialer { address, .. } => address.iter().any(|p| p == Protocol::P2pCircuit),
                    ConnectedPoint::Listener { local_addr, .. } => local_addr.iter().any(|p| p == Protocol::P2pCircuit),
                };
                if relayed {
                    self.relayed.entry(peer_id).or_default().push(connection_id);
                }
                if num_established.get() == 1 {
                    self.emit(Event::Connected { peer: peer_id, relayed });
                }
            }
            SwarmEvent::ConnectionClosed { peer_id, connection_id, num_established, .. } => {
                if let Some(ids) = self.relayed.get_mut(&peer_id) {
                    ids.retain(|id| *id != connection_id);
                }
                if self.relayed.get(&peer_id).is_none_or(Vec::is_empty) && self.punched.remove(&peer_id) {
                    self.emit(Event::HolePunched { peer: peer_id });
                }
                if num_established == 0 {
                    self.relayed.remove(&peer_id);
                    self.emit(Event::Disconnected { peer: peer_id });
                }
            }
            SwarmEvent::OutgoingConnectionError { peer_id: Some(peer), error, .. } => {
                if self.swarm.is_connected(&peer) {
                    return; // e.g. a losing hole-punch attempt; the peer is reachable
                }
                for reply in self.dials.remove(&peer).unwrap_or_default() {
                    let _ = reply.send(Err(Error::Dial(peer, error.to_string())));
                }
            }
            SwarmEvent::ListenerClosed { listener_id, reason, .. } => {
                let relay = self.reservations.iter().find(|(_, (l, _, _))| *l == listener_id).map(|(r, _)| *r);
                if let Some((_, _, reply)) = relay.and_then(|r| self.reservations.remove(&r)) {
                    let why = match reason {
                        Ok(()) => "relay listener closed".to_owned(),
                        Err(e) => e.to_string(),
                    };
                    let _ = reply.send(Err(Error::Reservation(why)));
                }
            }
            SwarmEvent::ExternalAddrConfirmed { address } => self.emit(Event::ExternalAddrConfirmed { addr: address }),
            SwarmEvent::Behaviour(event) => self.on_behaviour_event(event),
            _ => {}
        }
    }

    fn on_behaviour_event(&mut self, event: BehaviourEvent) {
        match event {
            BehaviourEvent::RelayClient(relay::client::Event::ReservationReqAccepted { relay_peer_id, renewal, .. }) => {
                if let Some((_, addr, reply)) = self.reservations.remove(&relay_peer_id) {
                    let _ = reply.send(Ok(addr));
                }
                self.emit(Event::Reserved { relay: relay_peer_id, renewal });
            }
            BehaviourEvent::Dcutr(dcutr::Event { remote_peer_id, result }) => match result {
                Ok(_) => {
                    let relayed = self.relayed.get(&remote_peer_id).cloned().unwrap_or_default();
                    if relayed.is_empty() {
                        self.emit(Event::HolePunched { peer: remote_peer_id });
                    } else {
                        self.punched.insert(remote_peer_id);
                        for id in relayed {
                            self.swarm.close_connection(id);
                        }
                    }
                }
                Err(e) => self.emit(Event::HolePunchFailed { peer: remote_peer_id, error: e.to_string() }),
            },
            BehaviourEvent::AutonatClient(autonat::v2::client::Event { tested_addr, result, .. }) => {
                self.emit(Event::Reachability { addr: tested_addr, reachable: result.is_ok() })
            }
            BehaviourEvent::RelayServer(event) => tracing::debug!(?event, "relay server"),
            _ => {}
        }
    }
}

/// A reliable, ordered message channel to one peer (the counterpart of an `RTCDataChannel`).
pub struct Channel {
    peer: PeerId,
    label: String,
    stream: Stream,
}

impl Channel {
    pub fn peer(&self) -> PeerId {
        self.peer
    }

    pub fn label(&self) -> &str {
        &self.label
    }

    /// Sends one message; waits while the peer's receive window is full.
    pub async fn send(&mut self, message: &[u8]) -> Result<()> {
        if message.len() > MAX_MESSAGE {
            return Err(Error::Io(std::io::Error::new(std::io::ErrorKind::InvalidInput, "message too large")));
        }
        self.stream.write_all(&(message.len() as u32).to_be_bytes()).await?;
        self.stream.write_all(message).await?;
        self.stream.flush().await?;
        Ok(())
    }

    /// Next message, or `None` once the peer closed the channel.
    pub async fn recv(&mut self) -> Result<Option<Vec<u8>>> {
        read_frame(&mut self.stream).await
    }

    pub async fn close(mut self) -> Result<()> {
        self.stream.close().await?;
        Ok(())
    }
}

async fn read_frame(stream: &mut Stream) -> Result<Option<Vec<u8>>> {
    let mut len = [0u8; 4];
    match stream.read_exact(&mut len).await {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let len = u32::from_be_bytes(len) as usize;
    if len > MAX_MESSAGE {
        return Err(Error::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, "message too large")));
    }
    let mut message = vec![0u8; len];
    stream.read_exact(&mut message).await?;
    Ok(Some(message))
}

/// Channels opened by remote peers, in the order their labels arrive.
pub struct IncomingChannels {
    rx: mpsc::Receiver<Channel>,
}

impl IncomingChannels {
    fn spawn(mut streams: libp2p_stream::IncomingStreams) -> Self {
        let (tx, rx) = mpsc::channel(16);
        tokio::spawn(async move {
            while let Some((peer, mut stream)) = streams.next().await {
                let tx = tx.clone();
                // Read each label on its own task so one silent peer can't hold up the others.
                tokio::spawn(async move {
                    let label = match tokio::time::timeout(LABEL_TIMEOUT, read_frame(&mut stream)).await {
                        Ok(Ok(Some(label))) => String::from_utf8_lossy(&label).into_owned(),
                        outcome => {
                            tracing::debug!(%peer, ?outcome, "dropping channel without a label");
                            return;
                        }
                    };
                    let _ = tx.send(Channel { peer, label, stream }).await;
                });
            }
        });
        Self { rx }
    }

    /// Next incoming channel, or `None` once the node has shut down.
    pub async fn next(&mut self) -> Option<Channel> {
        self.rx.recv().await
    }
}
