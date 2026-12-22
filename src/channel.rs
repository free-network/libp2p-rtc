//! Channels on app-registered protocols: message channels and raw streams. See PROTOCOL.md.

use std::collections::{HashMap, HashSet, VecDeque};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, StreamExt};
use libp2p::swarm::ConnectionId;
use libp2p::{Multiaddr, PeerId, Stream, StreamProtocol};
use tokio::sync::{broadcast, mpsc, watch, Notify, Semaphore};

use crate::{lock, Error, Meter, Node, Result, Shared, Tag, TorPolicy, WeakNode, MAX_MESSAGE};

/// Who gets new inbound streams, per protocol. Once a protocol is registered with libp2p it stays
/// registered: open channels keep working after `unregister` (dropping the `Incoming*` handle).
/// ponytail: peers then get a reset instead of "unsupported protocol"; drop the libp2p
/// registration once no channels are left if that distinction matters.
/// The second field: protocols whose v2 name (see [`v2_name`]) is registered too.
#[derive(Default)]
pub(crate) struct Protocols(HashMap<StreamProtocol, (Sink, TorPolicy)>, HashSet<StreamProtocol>);

/// What a message channel on `protocol` is negotiated as by nodes that speak v2 of the channel
/// protocol; older nodes know only `protocol` itself, so an opener offering both learns which
/// one the peer speaks before the first frame.
fn v2_name(protocol: &StreamProtocol) -> StreamProtocol {
    StreamProtocol::try_from_owned(format!("{protocol}+rtc/2")).expect("starts with /")
}

#[derive(Clone)]
enum Sink {
    Messages(mpsc::Sender<Channel>),
    Raw(mpsc::Sender<RawStream>),
}

impl Sink {
    fn is_closed(&self) -> bool {
        match self {
            Sink::Messages(tx) => tx.is_closed(),
            Sink::Raw(tx) => tx.is_closed(),
        }
    }
}

pub(crate) fn parse_protocol(protocol: &str) -> Result<StreamProtocol> {
    StreamProtocol::try_from_owned(protocol.to_owned()).map_err(|e| Error::BadProtocol(format!("{protocol:?}: {e}")))
}

impl Node {
    /// Accepts message channels that peers open on `protocol` (e.g. `/myapp/chat/1`). Fails with
    /// [`Error::ProtocolTaken`] while another handle accepts it; dropping the handle frees it.
    pub fn accept(&self, protocol: &str) -> Result<IncomingChannels> {
        self.accept_with(protocol, TorPolicy::Auto)
    }

    /// [`Node::accept`], for channels on connections `policy` allows; others are refused.
    pub fn accept_with(&self, protocol: &str, policy: TorPolicy) -> Result<IncomingChannels> {
        let (tx, rx) = mpsc::channel(16);
        self.register(protocol, Sink::Messages(tx), policy)?;
        Ok(IncomingChannels { rx })
    }

    /// Like [`Node::accept`], for raw streams: the bytes as they are, e.g. to serve a protocol
    /// other libp2p implementations speak.
    pub fn accept_raw(&self, protocol: &str) -> Result<IncomingStreams> {
        self.accept_raw_with(protocol, TorPolicy::Auto)
    }

    /// [`Node::accept_raw`], for streams on connections `policy` allows; others are reset.
    pub fn accept_raw_with(&self, protocol: &str, policy: TorPolicy) -> Result<IncomingStreams> {
        let (tx, rx) = mpsc::channel(16);
        self.register(protocol, Sink::Raw(tx), policy)?;
        Ok(IncomingStreams { rx })
    }

    fn register(&self, protocol: &str, sink: Sink, policy: TorPolicy) -> Result<()> {
        let protocol = parse_protocol(protocol)?;
        let mut protocols = lock(&self.protocols);
        match protocols.0.get(&protocol) {
            Some((existing, _)) if !existing.is_closed() => return Err(Error::ProtocolTaken(protocol.to_string())),
            Some(_) => {}
            None => {
                let incoming = self
                    .streams
                    .clone()
                    .accept(protocol.clone())
                    .map_err(|_| Error::ProtocolTaken(protocol.to_string()))?;
                crate::rt::spawn(accept_loop(self.downgrade(), protocol.clone(), incoming, false));
            }
        }
        if matches!(sink, Sink::Messages(_)) && !protocols.1.contains(&protocol) {
            let incoming = self
                .streams
                .clone()
                .accept(v2_name(&protocol))
                .map_err(|_| Error::ProtocolTaken(v2_name(&protocol).to_string()))?;
            crate::rt::spawn(accept_loop(self.downgrade(), protocol.clone(), incoming, true));
            protocols.1.insert(protocol.clone());
        }
        protocols.0.insert(protocol, (sink, policy));
        Ok(())
    }

    /// Opens a raw stream on `protocol` to a connected peer.
    pub async fn open_raw(&self, peer: PeerId, protocol: &str) -> Result<RawStream> {
        self.open_raw_with(peer, protocol, TorPolicy::Auto).await
    }

    /// [`Node::open_raw`] on a connection `policy` allows (see [`Node::connect_with`]).
    pub async fn open_raw_with(&self, peer: PeerId, protocol: &str, policy: TorPolicy) -> Result<RawStream> {
        let (stream, connection) = self.open_stream(peer, parse_protocol(protocol)?, policy).await?;
        Ok(RawStream { peer, connection, stream, meter: self.meter.clone(), _tag: self.tag(peer, protocol) })
    }

    /// A raw stream on `protocol` on one particular connection to `peer`.
    pub(crate) async fn open_raw_on(&self, peer: PeerId, connection: libp2p::swarm::ConnectionId, protocol: &str) -> Result<RawStream> {
        let stream = self.streams.clone().open_stream_on(connection, parse_protocol(protocol)?).await.map_err(|e| match e {
            libp2p_stream::OpenStreamError::UnsupportedProtocol(p) => Error::UnsupportedProtocol(p.to_string()),
            e => Error::OpenChannel(e.to_string()),
        })?;
        Ok(RawStream { peer, connection: Some(connection), stream, meter: self.meter.clone(), _tag: self.tag(peer, protocol) })
    }

    /// With [`TorPolicy::Auto`], on any connection (dialling if there's none); otherwise on an
    /// open connection the policy allows.
    /// A stream to `peer` on a connection `policy` allows (direct ones first), and which one:
    /// `None` only when not connected yet (libp2p-stream connects then).
    pub(crate) async fn open_stream(&self, peer: PeerId, protocol: StreamProtocol, policy: TorPolicy) -> Result<(Stream, Option<ConnectionId>)> {
        self.open_stream_any(peer, vec![protocol], policy).await.map(|(stream, connection, _)| (stream, connection))
    }

    /// A stream for a message channel on `protocol`, and whether the peer speaks v2 of the
    /// channel protocol (see [`v2_name`]).
    async fn open_channel_stream(&self, peer: PeerId, protocol: &StreamProtocol, policy: TorPolicy) -> Result<(Stream, Option<ConnectionId>, bool)> {
        let (stream, connection, took) = self.open_stream_any(peer, vec![v2_name(protocol), protocol.clone()], policy).await?;
        Ok((stream, connection, took != *protocol))
    }

    /// [`Node::open_stream`] offering `protocols`, in order of preference; and the one taken.
    async fn open_stream_any(&self, peer: PeerId, protocols: Vec<StreamProtocol>, policy: TorPolicy) -> Result<(Stream, Option<ConnectionId>, StreamProtocol)> {
        use libp2p_stream::OpenStreamError;
        let connection = self.connection_for(peer, policy).await?;
        let opened = match connection {
            Some(connection) => self.streams.clone().open_stream_on_any(connection, protocols).await,
            None if policy == TorPolicy::Auto => self.streams.clone().open_stream_any(peer, protocols).await,
            None => return Err(Error::OpenChannel(format!("no connection to {peer} that tor policy {policy:?} allows"))),
        };
        match opened {
            Ok((stream, took)) => Ok((stream, connection, took)),
            Err(OpenStreamError::UnsupportedProtocol(p)) => Err(Error::UnsupportedProtocol(p.to_string())),
            Err(e) => Err(Error::OpenChannel(e.to_string())),
        }
    }
}

/// `v2`: `incoming` is on the protocol's v2 name, for message channels only.
async fn accept_loop(node: WeakNode, protocol: StreamProtocol, mut incoming: libp2p_stream::IncomingStreams, v2: bool) {
    while let Some((peer, connection, stream)) = incoming.next().await {
        let Some(node) = node.upgrade() else { return };
        let registered = lock(&node.protocols).0.get(&protocol).cloned();
        let over_tor = match registered {
            Some((_, TorPolicy::Auto)) | None => false, // not looked at
            Some(_) => match node.over_tor(peer, connection).await {
                Ok(Some(over_tor)) => over_tor,
                _ => continue, // the connection is gone
            },
        };
        match registered {
            Some((_, policy)) if !policy.allows(over_tor) && matches!(registered, Some((Sink::Raw(_), _))) => {
                tracing::debug!(%peer, %protocol, ?policy, "dropping a raw stream on a connection the tor policy refuses");
            }
            Some((Sink::Raw(_), _)) if v2 => {
                tracing::debug!(%peer, %protocol, "dropping a message channel for a raw-stream protocol");
            }
            // Raw streams of an app that dropped its handle are dropped (reset).
            Some((Sink::Raw(tx), _)) => {
                let _tag = node.tag(peer, protocol.to_string());
                let _ = tx.try_send(RawStream { peer, connection: Some(connection), stream, meter: node.meter.clone(), _tag });
            }
            // Message channels may be resumes of open ones even after unregistering.
            Some((Sink::Messages(tx), policy)) => {
                let tx = (!tx.is_closed()).then_some((tx, policy));
                crate::rt::spawn(accept_channel(node, peer, connection, protocol.clone(), stream, tx, v2));
            }
            None => tracing::debug!(%peer, %protocol, "dropping a stream for an unregistered protocol"),
        }
    }
}

/// Message channels peers opened on one protocol.
pub struct IncomingChannels {
    rx: mpsc::Receiver<Channel>,
}

impl IncomingChannels {
    /// Next incoming channel, or `None` once the node has shut down.
    pub async fn next(&mut self) -> Option<Channel> {
        self.rx.recv().await
    }
}

/// Raw streams peers opened on one protocol.
pub struct IncomingStreams {
    rx: mpsc::Receiver<RawStream>,
}

impl IncomingStreams {
    /// Next incoming stream, or `None` once the node has shut down.
    pub async fn next(&mut self) -> Option<RawStream> {
        self.rx.recv().await
    }
}

/// A raw libp2p stream, counted in [`crate::Status::traffic`] and relay receipts.
pub struct RawStream {
    peer: PeerId,
    /// The connection it runs on, where known.
    pub(crate) connection: Option<libp2p::swarm::ConnectionId>,
    stream: Stream,
    meter: Shared<Meter>,
    _tag: Tag,
}

impl RawStream {
    pub fn peer(&self) -> PeerId {
        self.peer
    }
}

impl AsyncRead for RawStream {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<std::io::Result<usize>> {
        let poll = Pin::new(&mut self.stream).poll_read(cx, buf);
        if let Poll::Ready(Ok(n)) = poll {
            lock(&self.meter).record_received(self.peer, self.connection, n);
        }
        poll
    }
}

impl AsyncWrite for RawStream {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        let poll = Pin::new(&mut self.stream).poll_write(cx, buf);
        if let Poll::Ready(Ok(n)) = poll {
            lock(&self.meter).record(self.peer, self.connection, n);
        }
        poll
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    /// Half-close: we send nothing more; the peer reads EOF.
    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_close(cx)
    }
}

/// Messages a channel's sender may have in flight before the peer's app has read them.
pub const WINDOW: usize = 16;
/// Bytes of unacknowledged messages a channel sends ahead, alongside [`WINDOW`]. A larger message
/// still goes, alone.
pub const WINDOW_BYTES: usize = 4 * 1024 * 1024;

/// What a message takes of [`WINDOW_BYTES`].
fn byte_permits(len: usize) -> u32 {
    len.min(WINDOW_BYTES) as u32
}
/// How long a channel waits to be resumed after its stream broke.
pub const RESUME_TIMEOUT: Duration = Duration::from_secs(60);
/// How many ended channels a node remembers, to refuse resuming them (see [`Resumable`]).
const ENDED: usize = 4096;
/// How long the other side has to answer HELLO.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// Pause between attempts to reopen a broken channel.
const RETRY: Duration = Duration::from_secs(1);
/// How long a finished channel waits for the peer to close its side too.
const LINGER: Duration = Duration::from_secs(5);
/// How long a channel waits for the peer to take its GOAWAY before the node shuts down.
const GOODBYE: Duration = Duration::from_secs(1);
/// A v2 channel sends KEEPALIVE this often...
const KEEPALIVE: Duration = Duration::from_secs(5);
/// ...and stalls when nothing at all has come from the peer for this long: the stream is dead,
/// however its connection looks.
const SILENT: Duration = Duration::from_secs(30);

/// Where a channel is: carrying messages, waiting to be resumed, or finished.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChannelState {
    Open,
    /// The stream broke; the node is reconnecting. Nothing is lost if it comes back in time.
    Stalled,
    /// Finished: `None` if both sides closed cleanly.
    Closed(Option<CloseReason>),
}

/// Why a channel ended other than by both sides closing it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CloseReason {
    #[error("the channel was reset")]
    Reset,
    #[error("the channel couldn't be resumed in time")]
    ResumeTimeout,
    #[error("the peer broke the channel protocol: {0}")]
    Protocol(String),
    /// Sending after `close`, or on a channel that ended cleanly.
    #[error("the channel is closed")]
    Closed,
    /// The peer's node is shutting down, or restarting (it'll be back, without this channel).
    #[error("the peer is {}", if *restarting { "restarting" } else { "shutting down" })]
    PeerShutdown { restarting: bool },
}

/// One frame of the `messages` wire format: `u8 type | u32 BE length | body`.
#[derive(Debug, PartialEq, Eq)]
enum Frame {
    Hello { id: [u8; 16], received: u64 },
    /// The opener's HELLO on a new stream for a channel it already has: never opens one.
    Resume { id: [u8; 16], received: u64 },
    Data(Vec<u8>),
    Ack(u64),
    Fin,
    Reset,
    /// The sender dropped this many messages here ([`ChannelWriter::send_latest`]).
    Skip(u64),
    /// The sender's node is shutting down (or restarting): the channel ends.
    GoAway { restarting: bool },
    /// v2: the sender is still there (see [`KEEPALIVE`]).
    Keepalive,
}

impl Frame {
    fn encode(&self) -> Vec<u8> {
        let (kind, body) = match self {
            Frame::Hello { id, received } => (0, [&id[..], &received.to_be_bytes()].concat()),
            Frame::Data(message) => (1, message.clone()),
            Frame::Ack(upto) => (2, upto.to_be_bytes().to_vec()),
            Frame::Fin => (3, Vec::new()),
            Frame::Reset => (4, Vec::new()),
            Frame::Skip(n) => (5, n.to_be_bytes().to_vec()),
            Frame::GoAway { restarting } => (6, vec![u8::from(*restarting)]),
            Frame::Resume { id, received } => (7, [&id[..], &received.to_be_bytes()].concat()),
            Frame::Keepalive => (8, Vec::new()),
        };
        let mut bytes = Vec::with_capacity(5 + body.len());
        bytes.push(kind);
        bytes.extend_from_slice(&(body.len() as u32).to_be_bytes());
        bytes.extend_from_slice(&body);
        bytes
    }

    fn decode(kind: u8, body: Vec<u8>) -> std::io::Result<Frame> {
        let bad = |what: &str| std::io::Error::new(std::io::ErrorKind::InvalidData, what.to_owned());
        let u64_at = |b: &[u8]| u64::from_be_bytes(b.try_into().expect("8 bytes"));
        Ok(match (kind, body.len()) {
            (0, 24) => Frame::Hello { id: body[..16].try_into().expect("16 bytes"), received: u64_at(&body[16..]) },
            (1, _) => Frame::Data(body),
            (2, 8) => Frame::Ack(u64_at(&body)),
            (3, 0) => Frame::Fin,
            (4, 0) => Frame::Reset,
            (5, 8) => Frame::Skip(u64_at(&body)),
            (6, 1) if body[0] <= 1 => Frame::GoAway { restarting: body[0] == 1 },
            (7, 24) => Frame::Resume { id: body[..16].try_into().expect("16 bytes"), received: u64_at(&body[16..]) },
            (8, 0) => Frame::Keepalive,
            _ => return Err(bad("malformed channel frame")),
        })
    }
}

/// Writes one frame and counts it as channel traffic.
async fn write_frame(write: &mut (impl AsyncWrite + Unpin), frame: &Frame, peer: PeerId, meter: &Shared<Meter>) -> std::io::Result<()> {
    let bytes = frame.encode();
    write.write_all(&bytes).await?;
    write.flush().await?;
    lock(meter).record(peer, None, bytes.len());
    Ok(())
}

/// The highest frame type this node knows. A v2 peer skips types above the ones it knows, so
/// later versions can add frames without a new protocol name.
const LAST_FRAME_TYPE: u8 = 8;

/// The next frame, or `None` on a clean end of stream. `v2`: frame types we don't know are
/// skipped (see [`LAST_FRAME_TYPE`]); in v1 they're an error.
async fn read_frame(read: &mut (impl AsyncRead + Unpin), peer: PeerId, meter: &Shared<Meter>, v2: bool) -> std::io::Result<Option<Frame>> {
    loop {
        let mut header = [0u8; 5];
        match read.read_exact(&mut header).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(e),
        }
        let len = u32::from_be_bytes(header[1..].try_into().expect("4 bytes")) as usize;
        if len > MAX_MESSAGE {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "message too large"));
        }
        let mut body = vec![0u8; len];
        read.read_exact(&mut body).await?;
        lock(meter).record_received(peer, None, 5 + len);
        if v2 && header[0] > LAST_FRAME_TYPE {
            continue;
        }
        return Frame::decode(header[0], body).map(Some);
    }
}

/// A stream's read side that notes when bytes last came: a large message on a slow path is
/// progress too, long before it's a whole frame.
struct Heard<R> {
    read: R,
    at: Arc<std::sync::Mutex<crate::rt::Instant>>,
}

impl<R: AsyncRead + Unpin> AsyncRead for Heard<R> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<std::io::Result<usize>> {
        let polled = Pin::new(&mut self.read).poll_read(cx, buf);
        if let Poll::Ready(Ok(n)) = polled
            && n > 0
        {
            *lock(&self.at) = crate::rt::Instant::now();
        }
        polled
    }
}

async fn handshake(stream: &mut Stream, peer: PeerId, meter: &Shared<Meter>, v2: bool) -> std::io::Result<Option<Frame>> {
    match crate::rt::timeout(HANDSHAKE_TIMEOUT, read_frame(stream, peer, meter, v2)).await {
        Ok(frame) => frame,
        Err(_) => Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "no HELLO from the peer")),
    }
}

fn random_id() -> [u8; 16] {
    let mut id = [0u8; 16];
    getrandom::fill(&mut id).expect("OS randomness");
    id
}

/// A stream handed to a channel's driver: a fresh one, or the peer resuming it.
struct Attach {
    stream: Stream,
    /// The connection it's on, if known: when that closes, the stream is dead.
    connection: Option<ConnectionId>,
    /// What the peer has received: we resend everything after it.
    peer_received: u64,
    /// The acceptor answers the opener's HELLO; the opener has already exchanged them.
    say_hello: bool,
    /// What the opener's HELLO told the peer we have (unused when we say hello now).
    told: u64,
    /// Negotiated as v2 of the channel protocol (see [`v2_name`]).
    v2: bool,
}

/// A channel's peer, tor policy, where its resumes go, and its gauges.
type Registered = (PeerId, TorPolicy, mpsc::Sender<Attach>, Arc<Gauges>);

/// Channels that can be resumed, by id, and addresses we know for peers.
pub(crate) struct Resumable {
    channels: HashMap<[u8; 16], Registered>,
    /// Channels that ended here, newest last. An opener that has read nothing resumes with the
    /// HELLO that opens a channel, so this is how it's told apart once the channel is gone.
    /// ponytail: the last ENDED ids only; a node that ends more channels than that while a peer
    /// is still catching up forgets them (a node restart forgets them all).
    ended: VecDeque<[u8; 16]>,
    /// ponytail: grows with every peer dialled; prune if a node dials many short-lived peers.
    pub(crate) addrs: HashMap<PeerId, Vec<Multiaddr>>,
    /// Connections that closed, and to whom. yamux doesn't wake streams of a connection we closed
    /// ourselves (e.g. the relayed one after hole punching): a channel on it stalls at once, and
    /// one to the same peer whose connection it doesn't know probes its stream.
    pub(crate) closed: broadcast::Sender<(PeerId, ConnectionId)>,
    /// Set when the node shuts down: `Some(restarting)`. Channels tell their peers and end.
    pub(crate) going_away: watch::Sender<Option<bool>>,
}

impl Resumable {
    /// Whether a channel to `peer` asked for Tor only, so its Tor connection must stay.
    pub(crate) fn wants_tor(&self, peer: PeerId) -> bool {
        self.channels.values().any(|(p, policy, _, _)| *p == peer && *policy == TorPolicy::Only)
    }
}

impl Default for Resumable {
    fn default() -> Self {
        Self { channels: HashMap::new(), ended: VecDeque::new(), addrs: HashMap::new(), closed: broadcast::channel(64).0, going_away: watch::channel(None).0 }
    }
}

impl Node {
    /// Ends every channel, telling its peer we're shutting down or `restarting` (see
    /// [`CloseReason::PeerShutdown`]); new ones end at once. Waits up to two seconds for the peers
    /// to take it. [`Node::shutdown`] does this itself; call it first to say you're restarting, or
    /// before tearing down what holds the channels.
    /// Every open channel's flow control (see [`ChannelFlow`]).
    pub(crate) fn channel_flow(&self) -> Vec<ChannelFlow> {
        lock(&self.resumable).channels.values().map(|(peer, _, _, gauges)| gauges.flow(*peer)).collect()
    }

    pub async fn say_goodbye(&self, restarting: bool) {
        lock(&self.resumable).going_away.send_replace(Some(restarting));
        let deadline = crate::rt::Instant::now() + GOODBYE * 2;
        while !lock(&self.resumable).channels.is_empty() && crate::rt::Instant::now() < deadline {
            crate::rt::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Opens a reliable, ordered message channel on `protocol` to a connected peer. It survives
    /// the connection breaking, e.g. when hole punching replaces a relayed connection (see
    /// [`ChannelState::Stalled`]).
    pub async fn open_channel(&self, peer: PeerId, protocol: &str) -> Result<Channel> {
        self.open_channel_with(peer, protocol, TorPolicy::Auto).await
    }

    /// [`Node::open_channel`] on a connection `policy` allows (see [`Node::connect_with`]). The
    /// channel keeps to it: it resumes only on connections the policy allows.
    pub async fn open_channel_with(&self, peer: PeerId, protocol: &str, policy: TorPolicy) -> Result<Channel> {
        let protocol = parse_protocol(protocol)?;
        let id = random_id();
        // The connection can close under the handshake: hole punching replacing a relayed one,
        // or a clearnet one replacing Tor (`upgrade`). Once more, then, on what's there now; a
        // RESET is the peer's answer and final.
        let mut attempt = 0;
        let (stream, connection, v2) = loop {
            attempt += 1;
            let tried = async {
                let (mut stream, connection, v2) = self.open_channel_stream(peer, &protocol, policy).await?;
                write_frame(&mut stream, &Frame::Hello { id, received: 0 }, peer, &self.meter).await?;
                let answer = handshake(&mut stream, peer, &self.meter, v2).await?;
                Ok::<_, Error>(((stream, connection, v2), answer))
            };
            match tried.await {
                Ok((stream, Some(Frame::Hello { id: theirs, received: 0 }))) if theirs == id => break stream,
                Ok((_, Some(Frame::Reset))) => return Err(Error::OpenChannel(format!("{peer} refused the channel"))),
                Ok((_, Some(other))) => return Err(Error::OpenChannel(format!("{peer} answered {other:?} to HELLO"))),
                Ok((_, None)) if attempt > 1 => return Err(Error::OpenChannel(format!("{peer} refused the channel (closed the stream)"))),
                Err(e @ (Error::Io(_) | Error::OpenChannel(_))) if attempt == 1 => {
                    tracing::debug!(%peer, error = %e, "opening a channel failed, trying again");
                }
                Ok((_, None)) => tracing::debug!(%peer, "channel stream closed during HELLO, trying again"),
                Err(e) => return Err(e),
            }
            crate::rt::sleep(Duration::from_millis(200)).await;
        };
        let (channel, driver) = Driver::new(self.clone(), id, peer, protocol, true, policy);
        crate::rt::spawn(driver.run(Attach { stream, connection, peer_received: 0, say_hello: false, told: 0, v2 }));
        Ok(channel)
    }
}

/// Reads the opener's HELLO (or RESUME) and resumes the channel it names, or starts a new one.
/// `sink`: where new channels go, and the tor policy they get.
async fn accept_channel(
    node: Node,
    peer: PeerId,
    connection: ConnectionId,
    protocol: StreamProtocol,
    mut stream: Stream,
    sink: Option<(mpsc::Sender<Channel>, TorPolicy)>,
    v2: bool,
) {
    let (id, received, resuming) = match handshake(&mut stream, peer, &node.meter, v2).await {
        Ok(Some(Frame::Hello { id, received })) => (id, received, false),
        Ok(Some(Frame::Resume { id, received })) => (id, received, true),
        outcome => {
            tracing::debug!(%peer, %protocol, ?outcome, "dropping a stream without HELLO");
            return;
        }
    };
    let (resume, ended) = {
        let resumable = lock(&node.resumable);
        let resume = resumable.channels.get(&id).filter(|(p, _, _, _)| *p == peer).map(|(_, policy, tx, _)| (*policy, tx.clone()));
        (resume, resumable.ended.contains(&id))
    };
    // A resumed channel keeps its own policy; a new one gets its protocol's.
    let policy = resume.as_ref().map(|(policy, _)| *policy).or(sink.as_ref().map(|(_, policy)| *policy)).unwrap_or_default();
    let allowed = match policy {
        TorPolicy::Auto => true,
        _ => matches!(node.over_tor(peer, connection).await, Ok(Some(over_tor)) if policy.allows(over_tor)),
    };
    let attach = Attach { stream, connection: Some(connection), peer_received: received, say_hello: true, told: 0, v2 };
    if !allowed {
        tracing::debug!(%peer, %protocol, ?policy, "refusing a channel on a connection the tor policy refuses");
        return refuse(attach.stream, peer, &node.meter).await;
    }
    match (resume.map(|(_, tx)| tx), sink) {
        (Some(driver), _) => {
            tracing::debug!(%peer, %protocol, received, "peer is resuming a channel");
            if let Err(e) = driver.try_send(attach) {
                tracing::debug!(%peer, "channel is busy resuming, dropping the extra stream: {e}");
            }
        }
        // v1 nodes from before RESUME resume with HELLO: one that has read nothing says 0, as an
        // open does, so ended channels are remembered too. In v2 a HELLO only ever opens.
        (None, Some((sink, policy))) if !resuming && received == 0 && (v2 || !ended) => {
            let (channel, driver) = Driver::new(node.clone(), id, peer, protocol, false, policy);
            match sink.try_send(channel) {
                Ok(()) => {
                    crate::rt::spawn(driver.run(attach));
                }
                Err(_) => refuse(attach.stream, peer, &node.meter).await,
            }
        }
        // Unregistered, or resuming a channel that ended here or that we've forgotten.
        (None, _) => refuse(attach.stream, peer, &node.meter).await,
    }
}

async fn refuse(mut stream: Stream, peer: PeerId, meter: &Shared<Meter>) {
    let _ = write_frame(&mut stream, &Frame::Reset, peer, meter).await;
    let _ = stream.close().await;
}

/// What [`ChannelWriter::send_latest`] queued and the driver hasn't sent yet.
#[derive(Default)]
struct Latest {
    queue: VecDeque<Vec<u8>>,
    bytes: usize,
    /// Dropped since the last SKIP.
    dropped: u64,
}

#[derive(Default)]
struct LatestQueue {
    state: Shared<Latest>,
    notify: Notify,
}

/// The app's side of a channel; the driver task does the rest.
struct Consumed {
    count: AtomicU64,
    /// Bytes of the DATA counted in `count`.
    bytes: AtomicU64,
    notify: Notify,
}

/// What [`Node::flow`] reads of a channel, shared with its driver and handles.
struct Gauges {
    protocol: StreamProtocol,
    opener: bool,
    credit: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    latest: Arc<LatestQueue>,
    consumed: Arc<Consumed>,
    /// Frames (DATA, SKIP, FIN) and DATA bytes received from the peer; minus `consumed`, unread.
    received: AtomicU64,
    received_bytes: AtomicU64,
    resumes: AtomicU64,
    state: watch::Receiver<ChannelState>,
}

/// One channel's flow control, for [`Node::flow`].
#[derive(Debug, Clone, serde::Serialize)]
pub struct ChannelFlow {
    pub peer: PeerId,
    pub protocol: String,
    /// We opened it.
    pub opener: bool,
    /// `open`, `stalled` (waiting to resume) or `closing`.
    pub state: &'static str,
    /// Messages sent (or queued to send) that the peer's app hasn't read yet: at most [`WINDOW`].
    pub unacked: usize,
    /// Their bytes: at most [`WINDOW_BYTES`], or one larger message alone.
    pub unacked_bytes: usize,
    /// Messages [`ChannelWriter::send_latest`] holds back while the window is full: at most [`WINDOW`].
    pub latest_queued: usize,
    /// Frames received that our app hasn't read yet. The peer can't send more than
    /// `2 * WINDOW + 1` ahead (messages, a SKIP before each, FIN).
    pub unread: u64,
    pub unread_bytes: u64,
    /// Times it moved to a new stream.
    pub resumes: u64,
}

impl Gauges {
    fn flow(&self, peer: PeerId) -> ChannelFlow {
        let (received, consumed) = (self.received.load(Ordering::Relaxed), self.consumed.count.load(Ordering::Relaxed));
        let (received_bytes, consumed_bytes) = (self.received_bytes.load(Ordering::Relaxed), self.consumed.bytes.load(Ordering::Relaxed));
        ChannelFlow {
            peer,
            protocol: self.protocol.to_string(),
            opener: self.opener,
            state: match &*self.state.borrow() {
                ChannelState::Open => "open",
                ChannelState::Stalled => "stalled",
                ChannelState::Closed(_) => "closing",
            },
            unacked: WINDOW.saturating_sub(self.credit.available_permits()),
            unacked_bytes: WINDOW_BYTES.saturating_sub(self.bytes.available_permits()),
            latest_queued: lock(&self.latest.state).queue.len(),
            unread: received.saturating_sub(consumed),
            unread_bytes: received_bytes.saturating_sub(consumed_bytes),
            resumes: self.resumes.load(Ordering::Relaxed),
        }
    }
}

enum Outbound {
    Data(Vec<u8>),
    Fin,
    Reset,
}

enum Inbound {
    Data(Vec<u8>),
    Gap(u64),
    Fin,
}

/// A reliable, ordered message channel to one peer (the counterpart of an `RTCDataChannel`).
/// Dropping it closes our side, like [`Channel::close`]; [`Channel::reset`] aborts it.
pub struct Channel {
    reader: ChannelReader,
    writer: ChannelWriter,
}

impl Channel {
    pub fn peer(&self) -> PeerId {
        self.writer.peer
    }

    pub fn protocol(&self) -> &str {
        self.writer.protocol.as_ref()
    }

    /// Queues one message; waits while [`WINDOW`] messages are unread by the peer's app.
    pub async fn send(&mut self, message: &[u8]) -> Result<()> {
        self.writer.send(message).await
    }

    /// Like [`ChannelWriter::send_latest`].
    pub fn send_latest(&mut self, message: &[u8]) -> Result<()> {
        self.writer.send_latest(message)
    }

    /// Next message, or `None` once the peer closed its side.
    pub async fn recv(&mut self) -> Result<Option<Vec<u8>>> {
        self.reader.recv().await
    }

    /// Like [`ChannelReader::recv_frame`].
    pub async fn recv_frame(&mut self) -> Result<Option<crate::Frame>> {
        self.reader.recv_frame().await
    }

    /// Closes our side after the messages already queued; we can still receive.
    pub async fn close(&mut self) -> Result<()> {
        self.writer.close().await
    }

    /// Aborts the channel in both directions.
    pub fn reset(self) {
        self.writer.reset();
    }

    /// Watch for stalls, resumption and the end of the channel.
    pub fn state(&self) -> watch::Receiver<ChannelState> {
        self.writer.state.clone()
    }

    /// Separate halves, so one task can receive while another sends.
    pub fn split(self) -> (ChannelReader, ChannelWriter) {
        (self.reader, self.writer)
    }
}

/// Receiving half of a [`Channel`]. Dropping it while the peer still sends resets the channel.
pub struct ChannelReader {
    inbound: mpsc::UnboundedReceiver<Inbound>,
    consumed: Arc<Consumed>,
    state: watch::Receiver<ChannelState>,
    finished: bool,
}

impl ChannelReader {
    /// Next message, or `None` once the peer closed its side. Skips over messages the peer
    /// dropped (see [`ChannelReader::recv_frame`]).
    pub async fn recv(&mut self) -> Result<Option<Vec<u8>>> {
        loop {
            match self.recv_frame().await? {
                Some(crate::Frame::Data(message)) => return Ok(Some(message)),
                Some(crate::Frame::Gap(_) | crate::Frame::Header(_)) => {}
                None => return Ok(None),
            }
        }
    }

    /// Next message, or how many the peer dropped before it ([`ChannelWriter::send_latest`]), or
    /// `None` once the peer closed its side.
    pub async fn recv_frame(&mut self) -> Result<Option<crate::Frame>> {
        if self.finished {
            return Ok(None);
        }
        let item = self.inbound.recv().await;
        if let Some(item) = &item {
            if let Inbound::Data(message) = item {
                self.consumed.bytes.fetch_add(message.len() as u64, Ordering::Relaxed);
            }
            self.consumed.count.fetch_add(1, Ordering::Relaxed);
            self.consumed.notify.notify_one();
        }
        match item {
            Some(Inbound::Data(message)) => Ok(Some(crate::Frame::Data(message))),
            Some(Inbound::Gap(lost)) => Ok(Some(crate::Frame::Gap(lost))),
            Some(Inbound::Fin) => {
                self.finished = true;
                Ok(None)
            }
            None => match &*self.state.borrow() {
                ChannelState::Closed(Some(reason)) => Err(Error::Channel(reason.clone())),
                _ => Ok(None),
            },
        }
    }

    pub fn state(&self) -> watch::Receiver<ChannelState> {
        self.state.clone()
    }
}

/// Sending half of a [`Channel`]. Dropping it closes our side, like [`ChannelWriter::close`].
pub struct ChannelWriter {
    peer: PeerId,
    protocol: StreamProtocol,
    outbound: mpsc::UnboundedSender<Outbound>,
    credit: Arc<Semaphore>,
    /// Of [`WINDOW_BYTES`].
    bytes: Arc<Semaphore>,
    latest: Arc<LatestQueue>,
    state: watch::Receiver<ChannelState>,
    closed: bool,
}

impl ChannelWriter {
    /// Queues one message; waits while [`WINDOW`] messages or [`WINDOW_BYTES`] are unread by the
    /// peer's app.
    pub async fn send(&mut self, message: &[u8]) -> Result<()> {
        if message.len() > MAX_MESSAGE {
            return Err(Error::Io(std::io::Error::new(std::io::ErrorKind::InvalidInput, "message too large")));
        }
        if self.closed {
            return Err(Error::Channel(CloseReason::Closed));
        }
        let permit = self.credit.acquire().await.map_err(|_| self.ended())?;
        let bytes = self.bytes.acquire_many(byte_permits(message.len())).await.map_err(|_| self.ended())?;
        // Returned by the driver when the peer acknowledges the message.
        permit.forget();
        bytes.forget();
        self.outbound.send(Outbound::Data(message.to_vec())).map_err(|_| self.ended())
    }

    /// Like [`ChannelWriter::send`] without waiting: `false`, and nothing queued, while the
    /// window is full. For live data that's better dropped than late.
    pub fn try_send(&mut self, message: &[u8]) -> Result<bool> {
        if message.len() > MAX_MESSAGE {
            return Err(Error::Io(std::io::Error::new(std::io::ErrorKind::InvalidInput, "message too large")));
        }
        if self.closed {
            return Err(Error::Channel(CloseReason::Closed));
        }
        use tokio::sync::TryAcquireError::Closed;
        match (self.credit.try_acquire(), self.bytes.try_acquire_many(byte_permits(message.len()))) {
            (Ok(permit), Ok(bytes)) => {
                permit.forget();
                bytes.forget();
            }
            (Err(Closed), _) | (_, Err(Closed)) => return Err(self.ended()),
            _ => return Ok(false),
        }
        self.outbound.send(Outbound::Data(message.to_vec())).map_err(|_| self.ended())?;
        Ok(true)
    }

    /// Queues one message without ever waiting, for live data: when the peer is behind (the
    /// window is full), messages wait in a queue of at most [`WINDOW`] messages and
    /// [`WINDOW_BYTES`], and the oldest are dropped to make room. The peer learns how many were
    /// dropped ([`ChannelReader::recv_frame`]). Don't mix it with [`ChannelWriter::send`] on one
    /// channel: their messages may go out of order.
    pub fn send_latest(&mut self, message: &[u8]) -> Result<()> {
        if message.len() > MAX_MESSAGE {
            return Err(Error::Io(std::io::Error::new(std::io::ErrorKind::InvalidInput, "message too large")));
        }
        if self.closed || self.outbound.is_closed() {
            return Err(self.ended());
        }
        let mut latest = lock(&self.latest.state);
        latest.queue.push_back(message.to_vec());
        latest.bytes += message.len();
        while latest.queue.len() > WINDOW || (latest.bytes > WINDOW_BYTES && latest.queue.len() > 1) {
            let old = latest.queue.pop_front().expect("not empty");
            latest.bytes -= old.len();
            latest.dropped += 1;
        }
        drop(latest);
        self.latest.notify.notify_one();
        Ok(())
    }

    /// Messages we may send before the peer's app reads some (at most [`WINDOW`]).
    pub fn credit(&self) -> usize {
        self.credit.available_permits()
    }

    /// Closes our side once the messages already queued are sent; the peer's `recv` returns `None`.
    pub async fn close(&mut self) -> Result<()> {
        self.closed = true;
        self.outbound.send(Outbound::Fin).map_err(|_| self.ended())
    }

    /// Aborts the channel in both directions.
    pub fn reset(self) {
        let _ = self.outbound.send(Outbound::Reset);
    }

    pub fn state(&self) -> watch::Receiver<ChannelState> {
        self.state.clone()
    }

    fn ended(&self) -> Error {
        match &*self.state.borrow() {
            ChannelState::Closed(Some(reason)) => Error::Channel(reason.clone()),
            _ => Error::Channel(CloseReason::Closed),
        }
    }
}

/// The current stream of a channel. Its frames are read and written on tasks of their own: a
/// write can hang for as long as the connection takes to be found dead (the peer closed it, and
/// the close didn't reach us, as over Tor), and the driver must still take the peer's resume.
struct Link {
    /// To the writer; `None` once our side is closed.
    write: Option<mpsc::UnboundedSender<Frame>>,
    frames: mpsc::UnboundedReceiver<std::io::Result<Frame>>,
    reader: crate::rt::JoinHandle,
    connection: Option<ConnectionId>,
    /// Negotiated as v2: KEEPALIVE goes both ways (see [`SILENT`]).
    v2: bool,
    /// When bytes last came from the peer.
    heard: Arc<std::sync::Mutex<crate::rt::Instant>>,
    /// Dropped with the link: the writer then has `LINGER` to send what's queued.
    _alive: tokio::sync::oneshot::Sender<()>,
}

impl Link {
    /// Queues `frame`; a write that fails comes back on `frames`. What the channel queues is
    /// bounded by its window.
    fn send(&self, frame: Frame) -> std::io::Result<()> {
        match &self.write {
            Some(tx) if tx.send(frame).is_ok() => Ok(()),
            _ => Err(std::io::Error::new(std::io::ErrorKind::BrokenPipe, "channel stream closed")),
        }
    }

    /// Closes our side once what's queued is out.
    fn close(&mut self) {
        self.write = None;
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

enum Pumped {
    /// Both sides closed and every frame was acknowledged.
    Done,
    /// The stream broke.
    Lost,
    /// The peer resumed on a new stream before we noticed the old one break.
    Reattach(Attach),
    Ended(CloseReason),
}

/// Frames we sent and the peer hasn't acknowledged yet.
enum Sent {
    Data(Vec<u8>),
    Skip(u64),
    Fin,
}

struct Driver {
    /// Holds the protocol as a purpose on the peer while the channel lasts.
    _tag: Tag,
    node: Node,
    id: [u8; 16],
    peer: PeerId,
    protocol: StreamProtocol,
    opener: bool,
    /// Which connections may carry it, on resume too.
    policy: TorPolicy,
    unacked: VecDeque<Sent>,
    /// Sequence number of `unacked[0]`. DATA and FIN each take one.
    base: u64,
    fin_queued: bool,
    received: u64,
    /// Bytes of the DATA counted in `received`.
    received_bytes: u64,
    peer_fin: bool,
    /// What we last told the peer our app has read (ACK or HELLO).
    acked_to_peer: u64,
    /// Frames the peer resends after a resume that we already hold: dropped as they come.
    skip: u64,
    reader_gone: bool,
    /// False once every writer handle is gone.
    outbound_open: bool,
    consumed: Arc<Consumed>,
    outbound: mpsc::UnboundedReceiver<Outbound>,
    inbound: mpsc::UnboundedSender<Inbound>,
    credit: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    latest: Arc<LatestQueue>,
    /// The app closed while `latest` still held messages: FIN goes once they're out.
    fin_after_latest: bool,
    /// The bytes of the DATA counted in `acked_to_peer`.
    bytes_acked_to_peer: u64,
    state: watch::Sender<ChannelState>,
    attach: mpsc::Receiver<Attach>,
    gauges: Arc<Gauges>,
}

impl Driver {
    fn new(node: Node, id: [u8; 16], peer: PeerId, protocol: StreamProtocol, opener: bool, policy: TorPolicy) -> (Channel, Driver) {
        let (outbound_tx, outbound) = mpsc::unbounded_channel();
        let (inbound, inbound_rx) = mpsc::unbounded_channel();
        let (attach_tx, attach) = mpsc::channel(2);
        let (state, state_rx) = watch::channel(ChannelState::Open);
        let consumed = Arc::new(Consumed { count: AtomicU64::new(0), bytes: AtomicU64::new(0), notify: Notify::new() });
        let credit = Arc::new(Semaphore::new(WINDOW));
        let bytes = Arc::new(Semaphore::new(WINDOW_BYTES));
        let latest = Arc::new(LatestQueue::default());
        let _tag = node.tag(peer, protocol.to_string());
        let gauges = Arc::new(Gauges {
            protocol: protocol.clone(),
            opener,
            credit: credit.clone(),
            bytes: bytes.clone(),
            latest: latest.clone(),
            consumed: consumed.clone(),
            received: AtomicU64::new(0),
            received_bytes: AtomicU64::new(0),
            resumes: AtomicU64::new(0),
            state: state_rx.clone(),
        });
        lock(&node.resumable).channels.insert(id, (peer, policy, attach_tx, gauges.clone()));
        let channel = Channel {
            reader: ChannelReader { inbound: inbound_rx, consumed: consumed.clone(), state: state_rx.clone(), finished: false },
            writer: ChannelWriter { peer, protocol: protocol.clone(), outbound: outbound_tx, credit: credit.clone(), bytes: bytes.clone(), latest: latest.clone(), state: state_rx, closed: false },
        };
        let driver = Driver {
            _tag,
            node,
            id,
            peer,
            protocol,
            opener,
            policy,
            unacked: VecDeque::new(),
            base: 0,
            fin_queued: false,
            received: 0,
            received_bytes: 0,
            peer_fin: false,
            acked_to_peer: 0,
            skip: 0,
            reader_gone: false,
            outbound_open: true,
            consumed,
            outbound,
            inbound,
            credit,
            bytes,
            latest,
            fin_after_latest: false,
            bytes_acked_to_peer: 0,
            state,
            attach,
            gauges,
        };
        (channel, driver)
    }

    async fn run(mut self, first: Attach) {
        let mut next = Some(first);
        let mut started = false;
        let end = loop {
            let attach = match next.take() {
                Some(attach) => attach,
                None => match self.resume().await {
                    Ok(attach) => attach,
                    Err(reason) => break Some(reason),
                },
            };
            let Ok(link) = self.attach(attach).await else { continue };
            if started {
                self.gauges.resumes.fetch_add(1, Ordering::Relaxed);
            }
            started = true;
            self.state.send_if_modified(|s| std::mem::replace(s, ChannelState::Open) != ChannelState::Open);
            match self.pump(link).await {
                Pumped::Done => break None,
                Pumped::Lost => tracing::debug!(peer = %self.peer, protocol = %self.protocol, "channel stalled"),
                Pumped::Reattach(attach) => {
                    tracing::debug!(peer = %self.peer, protocol = %self.protocol, "channel moved to a new stream");
                    next = Some(attach);
                }
                Pumped::Ended(reason) => break Some(reason),
            }
        };
        {
            let mut resumable = lock(&self.node.resumable);
            resumable.channels.remove(&self.id);
            if resumable.ended.len() == ENDED {
                resumable.ended.pop_front();
            }
            resumable.ended.push_back(self.id);
        }
        self.state.send_replace(ChannelState::Closed(end));
        self.credit.close();
        self.bytes.close();
    }

    /// Takes over `stream`: HELLO if we're the acceptor, then resend what the peer is missing.
    async fn attach(&mut self, attach: Attach) -> std::io::Result<Link> {
        let (read, write) = attach.stream.split();
        let v2 = attach.v2;
        // HELLO says what our app has read, not what we hold: the peer gets credit only for what
        // was read, so resuming never lets it send past the window. It resends the rest, and we
        // drop the copies of what we already hold (`skip`).
        let consumed = (self.consumed.count.load(Ordering::Relaxed), self.consumed.bytes.load(Ordering::Relaxed));
        let told = if attach.say_hello { consumed.0 } else { attach.told };
        (self.acked_to_peer, self.bytes_acked_to_peer) = (told, consumed.1);
        self.skip = self.received.saturating_sub(told);
        self.drop_acked(attach.peer_received);
        let (frames_tx, frames) = mpsc::unbounded_channel();
        let (peer, meter) = (self.peer, self.node.meter.clone());
        let (write_tx, mut queue) = mpsc::unbounded_channel();
        let (alive, gone) = tokio::sync::oneshot::channel::<()>();
        // Weak: the reader ending (EOF) must still end `frames` while a write hangs.
        let (errors, writer_meter) = (frames_tx.downgrade(), meter.clone());
        crate::rt::spawn(async move {
            let writing = std::pin::pin!(async move {
                let mut write = write;
                while let Some(frame) = queue.recv().await {
                    write_frame(&mut write, &frame, peer, &writer_meter).await?;
                }
                write.close().await
            });
            let outcome = match futures::future::select(writing, gone).await {
                futures::future::Either::Left((outcome, _)) => outcome,
                // The link was dropped (ended, or moved to a new stream): what's queued gets a moment.
                futures::future::Either::Right((_, writing)) => crate::rt::timeout(LINGER, writing).await.unwrap_or(Ok(())),
            };
            if let (Err(e), Some(errors)) = (outcome, errors.upgrade()) {
                let _ = errors.send(Err(e));
            }
        });
        let heard = Arc::new(std::sync::Mutex::new(crate::rt::Instant::now()));
        let at = heard.clone();
        let reader = crate::rt::spawn(async move {
            let mut read = Heard { read, at };
            loop {
                match read_frame(&mut read, peer, &meter, v2).await {
                    Ok(Some(frame)) => {
                        if frames_tx.send(Ok(frame)).is_err() {
                            return;
                        }
                    }
                    Ok(None) => return,
                    Err(e) => {
                        let _ = frames_tx.send(Err(e));
                        return;
                    }
                }
            }
        });
        let link = Link { write: Some(write_tx), frames, reader, connection: attach.connection, v2, heard, _alive: alive };
        if attach.say_hello {
            link.send(Frame::Hello { id: self.id, received: told })?;
        }
        for sent in &self.unacked {
            link.send(match sent {
                Sent::Data(message) => Frame::Data(message.clone()),
                Sent::Skip(n) => Frame::Skip(*n),
                Sent::Fin => Frame::Fin,
            })?;
        }
        Ok(link)
    }

    /// Forgets frames the peer has, and returns their credit to the app.
    fn drop_acked(&mut self, upto: u64) {
        while self.base < upto {
            match self.unacked.pop_front() {
                Some(Sent::Data(message)) => {
                    self.credit.add_permits(1);
                    self.bytes.add_permits(byte_permits(message.len()) as usize);
                }
                Some(Sent::Fin | Sent::Skip(_)) => {}
                None => break, // the peer claims more than we sent; ignore the excess
            }
            self.base += 1;
        }
    }

    fn done(&self) -> bool {
        self.fin_queued && self.unacked.is_empty() && self.peer_fin && self.acked_to_peer == self.received
    }

    async fn pump(&mut self, mut link: Link) -> Pumped {
        let (mut closed, mut going_away) = {
            let resumable = lock(&self.node.resumable);
            (resumable.closed.subscribe(), resumable.going_away.subscribe())
        };
        let latest = self.latest.clone();
        // A connection that closed before we subscribed (while the stream was being opened or
        // resumed) told nobody: probe the stream once now, like on a `closed` event.
        let probed = link.send(Frame::Ack(self.acked_to_peer));
        if let Err(e) = probed.and(self.pull_latest(&mut link).await) {
            tracing::debug!(peer = %self.peer, error = %e, "channel stream broke");
            return Pumped::Lost;
        }
        let mut keepalive = crate::rt::Instant::now() + KEEPALIVE;
        loop {
            if self.done() {
                // Let the peer read our last ACK, then wait for it to close its side too.
                link.close();
                let _ = crate::rt::timeout(LINGER, async { while link.frames.recv().await.is_some() {} }).await;
                return Pumped::Done;
            }
            let written = tokio::select! {
                biased;
                attach = self.attach.recv() => match attach {
                    Some(attach) => return Pumped::Reattach(attach),
                    None => Ok(()),
                },
                frame = link.frames.recv() => match frame {
                    // An ACK may make room for what `send_latest` queued.
                    Some(Ok(frame)) => match self.on_frame(frame, &mut link).await {
                        Ok(None) => self.pull_latest(&mut link).await,
                        Ok(Some(end)) => return end,
                        Err(e) => Err(e),
                    },
                    Some(Err(e)) => Err(e),
                    None => return Pumped::Lost,
                },
                out = self.outbound.recv(), if self.outbound_open => match self.on_outbound(out) {
                    Ok(Some(frame)) => link.send(frame),
                    Ok(None) => Ok(()),
                    Err(reason) => {
                        let _ = link.send(Frame::Reset);
                        return Pumped::Ended(reason);
                    }
                },
                () = self.inbound.closed(), if !self.reader_gone => {
                    // Nobody will read what's queued: count it as consumed.
                    self.reader_gone = true;
                    self.consumed.count.store(self.received, Ordering::Relaxed);
                    self.consumed.bytes.store(self.received_bytes, Ordering::Relaxed);
                    self.ack(&mut link).await
                }
                () = self.consumed.notify.notified() => self.ack(&mut link).await,
                () = latest.notify.notified() => self.pull_latest(&mut link).await,
                () = crate::rt::sleep_until(keepalive), if link.v2 => {
                    keepalive += KEEPALIVE;
                    let silent = crate::rt::Instant::now().duration_since(*lock(&link.heard));
                    if silent >= SILENT {
                        tracing::debug!(peer = %self.peer, ?silent, "the peer went quiet on the channel");
                        return Pumped::Lost;
                    }
                    link.send(Frame::Keepalive)
                }
                Ok(restarting) = async { going_away.wait_for(Option::is_some).await.map(|r| r.unwrap_or_default()) } => {
                    let _ = link.send(Frame::GoAway { restarting });
                    // Until the peer has it and drops its end: closing the connection right away could lose it.
                    link.close();
                    let _ = crate::rt::timeout(GOODBYE, async { while link.frames.recv().await.is_some() {} }).await;
                    return Pumped::Ended(CloseReason::Closed);
                }
                gone = closed.recv() => match gone {
                    Ok((peer, _)) if peer != self.peer => Ok(()),
                    Ok((_, connection)) if link.connection == Some(connection) => {
                        tracing::debug!(peer = %self.peer, "the channel's connection closed");
                        return Pumped::Lost;
                    }
                    // A repeated ACK changes nothing for the peer, and fails on a dead stream.
                    _ => link.send(Frame::Ack(self.acked_to_peer)),
                },
            };
            if let Err(e) = written {
                tracing::debug!(peer = %self.peer, error = %e, "channel stream broke");
                return Pumped::Lost;
            }
        }
    }

    /// Handles one frame from the peer; `Some` ends the stream.
    async fn on_frame(&mut self, frame: Frame, link: &mut Link) -> std::io::Result<Option<Pumped>> {
        if self.skip > 0 && matches!(frame, Frame::Data(_) | Frame::Skip(_) | Frame::Fin) {
            // A resend of what we held when the stream was resumed.
            self.skip -= 1;
            return Ok(None);
        }
        match frame {
            Frame::Data(message) => {
                self.received += 1;
                self.received_bytes += message.len() as u64;
                self.gauges.received.store(self.received, Ordering::Relaxed);
                self.gauges.received_bytes.store(self.received_bytes, Ordering::Relaxed);
                // What an honest sender has unacknowledged: WINDOW messages, a SKIP before each,
                // and FIN; in bytes WINDOW_BYTES, or one larger message alone.
                if self.received - self.acked_to_peer > 2 * WINDOW as u64 + 1
                    || self.received_bytes - self.bytes_acked_to_peer > MAX_MESSAGE as u64
                {
                    let _ = link.send(Frame::Reset);
                    return Ok(Some(Pumped::Ended(CloseReason::Protocol("sent past the window".into()))));
                }
                if self.reader_gone || self.inbound.send(Inbound::Data(message)).is_err() {
                    // Like TCP: data for a closed reader resets the channel.
                    let _ = link.send(Frame::Reset);
                    return Ok(Some(Pumped::Ended(CloseReason::Reset)));
                }
            }
            Frame::Skip(lost) if !self.peer_fin => {
                self.received += 1;
                self.gauges.received.store(self.received, Ordering::Relaxed);
                if self.reader_gone || self.inbound.send(Inbound::Gap(lost)).is_err() {
                    self.consumed.count.fetch_add(1, Ordering::Relaxed);
                    self.ack(link).await?;
                }
            }
            Frame::Fin if !self.peer_fin => {
                self.received += 1;
                self.gauges.received.store(self.received, Ordering::Relaxed);
                self.peer_fin = true;
                if self.reader_gone || self.inbound.send(Inbound::Fin).is_err() {
                    self.consumed.count.fetch_add(1, Ordering::Relaxed);
                    self.ack(link).await?;
                }
            }
            Frame::Ack(upto) => self.drop_acked(upto),
            Frame::Reset => return Ok(Some(Pumped::Ended(CloseReason::Reset))),
            Frame::GoAway { restarting } => return Ok(Some(Pumped::Ended(CloseReason::PeerShutdown { restarting }))),
            Frame::Keepalive => {}
            other => {
                let _ = link.send(Frame::Reset);
                return Ok(Some(Pumped::Ended(CloseReason::Protocol(format!("unexpected {other:?}")))));
            }
        }
        Ok(None)
    }

    /// Queues what the app sent; returns the frame to write now, if any.
    fn on_outbound(&mut self, out: Option<Outbound>) -> std::result::Result<Option<Frame>, CloseReason> {
        self.outbound_open &= out.is_some();
        match out {
            Some(Outbound::Reset) => Err(CloseReason::Reset),
            Some(Outbound::Data(message)) if !self.fin_queued => {
                self.unacked.push_back(Sent::Data(message.clone()));
                Ok(Some(Frame::Data(message)))
            }
            // close(), or every writer handle dropped, while `send_latest` messages wait: after them.
            Some(Outbound::Fin) | None if !self.fin_queued && !lock(&self.latest.state).queue.is_empty() => {
                self.fin_after_latest = true;
                Ok(None)
            }
            Some(Outbound::Fin) | None if !self.fin_queued => {
                self.fin_queued = true;
                self.unacked.push_back(Sent::Fin);
                Ok(Some(Frame::Fin))
            }
            // Data after close() is refused by the writer; the queue closing after FIN is expected.
            _ => Ok(None),
        }
    }

    /// Sends what [`ChannelWriter::send_latest`] queued, as far as the window allows: a SKIP first
    /// for what it dropped, and FIN once it's empty if the app has closed.
    async fn pull_latest(&mut self, link: &mut Link) -> std::io::Result<()> {
        while !self.fin_queued {
            let next = {
                let mut latest = lock(&self.latest.state);
                match latest.queue.front() {
                    None => None,
                    Some(front) => {
                        let (Ok(permit), Ok(bytes)) = (self.credit.try_acquire(), self.bytes.try_acquire_many(byte_permits(front.len()))) else {
                            return Ok(()); // the window is full; an ACK brings us back
                        };
                        permit.forget();
                        bytes.forget();
                        let message = latest.queue.pop_front().expect("not empty");
                        latest.bytes -= message.len();
                        Some((message, std::mem::take(&mut latest.dropped)))
                    }
                }
            };
            let Some((message, dropped)) = next else {
                if self.fin_after_latest {
                    self.fin_queued = true;
                    self.unacked.push_back(Sent::Fin);
                    link.send(Frame::Fin)?;
                }
                return Ok(());
            };
            if dropped > 0 {
                self.unacked.push_back(Sent::Skip(dropped));
                link.send(Frame::Skip(dropped))?;
            }
            self.unacked.push_back(Sent::Data(message.clone()));
            link.send(Frame::Data(message))?;
        }
        Ok(())
    }

    /// Acknowledges what the app has read, every half window (in messages or bytes) or once it
    /// has caught up.
    async fn ack(&mut self, link: &mut Link) -> std::io::Result<()> {
        let (consumed, bytes) = (self.consumed.count.load(Ordering::Relaxed), self.consumed.bytes.load(Ordering::Relaxed));
        // `acked_to_peer` may trail what the app has read: after a resume it is what our HELLO said.
        let half = consumed.saturating_sub(self.acked_to_peer) >= WINDOW as u64 / 2
            || bytes.saturating_sub(self.bytes_acked_to_peer) >= WINDOW_BYTES as u64 / 2;
        if consumed > self.acked_to_peer && (half || consumed == self.received) {
            link.send(Frame::Ack(consumed))?;
            (self.acked_to_peer, self.bytes_acked_to_peer) = (consumed, bytes);
        }
        Ok(())
    }

    /// Waits for the channel to come back on a new stream. The opener reopens it; both sides
    /// redial the peer if they know its addresses.
    async fn resume(&mut self) -> std::result::Result<Attach, CloseReason> {
        self.state.send_replace(ChannelState::Stalled);
        tracing::debug!(peer = %self.peer, protocol = %self.protocol, opener = self.opener, "resuming channel");
        let deadline = crate::rt::Instant::now() + RESUME_TIMEOUT;
        let mut going_away = lock(&self.node.resumable).going_away.subscribe();
        let mut tries = 0u32;
        let mut legacy = false;
        loop {
            let node = self.node.clone();
            // What our app has read (see `attach`).
            let consumed = self.consumed.count.load(Ordering::Relaxed);
            let (peer, protocol, id, received, opener, policy) =
                (self.peer, self.protocol.clone(), self.id, consumed, self.opener, self.policy);
            let attempt = async move {
                if tries > 0 {
                    crate::rt::sleep(RETRY).await;
                }
                reconnect(&node, peer, policy).await;
                if !opener {
                    return std::future::pending().await;
                }
                reopen(&node, peer, protocol, id, received, policy, legacy).await
            };
            tokio::select! {
                () = crate::rt::sleep_until(deadline) => return Err(CloseReason::ResumeTimeout),
                // No stream to say goodbye on.
                Ok(()) = async { going_away.wait_for(Option::is_some).await.map(|_| ()) } => return Err(CloseReason::Closed),
                Some(attach) = self.attach.recv() => return Ok(attach),
                outcome = attempt => match outcome {
                    Ok(attach) => return Ok(attach),
                    Err(Reopen::Fatal(reason)) => return Err(reason),
                    Err(Reopen::Retry(why)) => {
                        tracing::debug!(peer = %self.peer, %why, "couldn't resume the channel yet");
                        tries += 1;
                    }
                    Err(Reopen::Unanswered(why)) => {
                        tracing::debug!(peer = %self.peer, %why, "no answer to RESUME: trying HELLO, as nodes before it resume");
                        legacy = true;
                        tries += 1;
                    }
                },
                out = self.outbound.recv(), if self.outbound_open => {
                    // Keep taking what the app sends (credit bounds it); it goes out on resume.
                    self.on_outbound(out)?;
                }
            }
        }
    }
}

enum Reopen {
    Retry(String),
    /// The peer dropped the stream on our RESUME without an answer: a node from before RESUME.
    Unanswered(String),
    Fatal(CloseReason),
}

/// Connects to `peer` again: known addresses first, then discovery. A no-op while connected.
async fn reconnect(node: &Node, peer: PeerId, policy: TorPolicy) {
    match crate::rt::timeout(Duration::from_secs(20), node.connect_with(peer, None, policy)).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => tracing::debug!(%peer, error = %e, "reconnecting failed"),
        Err(_) => tracing::debug!(%peer, "reconnecting timed out"),
    }
}

async fn reopen(
    node: &Node,
    peer: PeerId,
    protocol: StreamProtocol,
    id: [u8; 16],
    received: u64,
    policy: TorPolicy,
    legacy: bool,
) -> std::result::Result<Attach, Reopen> {
    let retry = |e: &dyn std::fmt::Display| Reopen::Retry(e.to_string());
    let (mut stream, connection, v2) = crate::rt::timeout(HANDSHAKE_TIMEOUT, node.open_channel_stream(peer, &protocol, policy))
        .await
        .map_err(|e| retry(&e))?
        .map_err(|e| retry(&e))?;
    // A v1 node from before RESUME can't read it and drops the stream: no answer, but no
    // timeout. Only a v1 peer can be one: a v2 peer always gets RESUME.
    let unanswered = |why: String| if legacy || v2 { Reopen::Retry(why) } else { Reopen::Unanswered(why) };
    let hello = if legacy && !v2 { Frame::Hello { id, received } } else { Frame::Resume { id, received } };
    write_frame(&mut stream, &hello, peer, &node.meter).await.map_err(|e| retry(&e))?;
    let answer = handshake(&mut stream, peer, &node.meter, v2).await.map_err(|e| match e.kind() {
        std::io::ErrorKind::TimedOut => retry(&e),
        _ => unanswered(e.to_string()),
    })?;
    match answer {
        Some(Frame::Hello { id: theirs, received: peer_received }) if theirs == id => {
            Ok(Attach { stream, connection, peer_received, say_hello: false, told: received, v2 })
        }
        // The peer has forgotten the channel (it ended there, or the peer restarted).
        Some(Frame::Reset) => Err(Reopen::Fatal(CloseReason::Reset)),
        None => Err(unanswered("stream closed during HELLO".into())),
        Some(other) => Err(Reopen::Fatal(CloseReason::Protocol(format!("answered {other:?} to HELLO")))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frames_round_trip_and_reject_garbage() {
        let frames = [
            Frame::Hello { id: [7; 16], received: 1 << 40 },
            Frame::Resume { id: [7; 16], received: 3 },
            Frame::Data(b"hi".to_vec()),
            Frame::Data(Vec::new()),
            Frame::Ack(42),
            Frame::Fin,
            Frame::Reset,
            Frame::GoAway { restarting: true },
            Frame::GoAway { restarting: false },
            Frame::Skip(3),
            Frame::Keepalive,
        ];
        for frame in frames {
            let bytes = frame.encode();
            assert_eq!(u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize, bytes.len() - 5);
            assert_eq!(Frame::decode(bytes[0], bytes[5..].to_vec()).unwrap(), frame);
        }
        assert!(Frame::decode(2, vec![0; 7]).is_err(), "short ACK");
        assert!(Frame::decode(3, vec![1]).is_err(), "FIN with a body");
        assert!(Frame::decode(9, Vec::new()).is_err(), "unknown type");
        assert!(Frame::decode(6, vec![2]).is_err(), "GOAWAY with a bad flag");
    }
}
