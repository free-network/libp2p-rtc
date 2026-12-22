//! Onion relay: a relay dials an onion address over Tor for a peer without Tor (a browser) and
//! pipes the bytes to a stream on that peer's connection to it. Noise runs end to end across the
//! pipe. The peer pays like for a relay circuit. See DESIGN.md, "Browsers", and PROTOCOL.md,
//! "Onion relay".

use std::io;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;

use futures::future::{BoxFuture, Ready};
use futures::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use libp2p::core::transport::{DialOpts, ListenerId, TransportError, TransportEvent};
use libp2p::core::Transport;
use libp2p::multiaddr::{Onion3Addr, Protocol};
use libp2p::{Multiaddr, PeerId, StreamProtocol};
use serde::{Deserialize, Serialize};

use crate::metering::Ledger;
use crate::{lock, rt, Shared};

pub const PROTOCOL: &str = "/libp2p-rtc/onion-relay/1";

/// What a relay allows; part of [`crate::RelayLimits`], and announced with it. Bytes and duration
/// per pipe are the circuit limits'.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OnionRelayLimits {
    pub max_pipes: usize,
    pub max_pipes_per_peer: usize,
    /// Tor dials in progress: an onion-service rendezvous takes seconds and holds circuits.
    pub max_pending_dials: usize,
    pub dial_timeout: Duration,
}

impl Default for OnionRelayLimits {
    fn default() -> Self {
        Self { max_pipes: 16, max_pipes_per_peer: 2, max_pending_dials: 8, dial_timeout: Duration::from_secs(60) }
    }
}

/// The relay's answer to a request, one byte.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Answer {
    /// The pipe is open: from here on the stream carries the onion address's bytes.
    Ok = 0,
    /// Not relaying now (no public address confirmed yet), or not serving onion pipes.
    Off = 1,
    /// Out of credit: pay (`/libp2p-rtc/metering/1`) and try again.
    NoCredit = 2,
    /// Too many pipes or Tor dials, in total or for this peer.
    Full = 3,
    /// Tor couldn't connect to the onion address.
    Unreachable = 4,
    /// Tor didn't connect within the relay's `dial_timeout`.
    Timeout = 5,
}

impl Answer {
    fn from_byte(byte: u8) -> Option<Answer> {
        [Answer::Ok, Answer::Off, Answer::NoCredit, Answer::Full, Answer::Unreachable, Answer::Timeout].into_iter().find(|a| *a as u8 == byte)
    }
}

/// A request: the onion address's 35 bytes, then its port as `u16` BE.
const REQUEST_LEN: usize = 37;

/// What a libp2p dialer sends first (multistream-select's header, length-prefixed): the relay
/// passes on nothing else, so its pipes carry libp2p, not any traffic to any onion service.
#[cfg(not(target_arch = "wasm32"))]
const MULTISTREAM: &[u8; 20] = b"\x13/multistream/1.0.0\n";

/// `<relay addr>/p2p/<relay>/p2p-circuit/onion3/<addr>:<port>[/p2p/<peer>]` → (relay, onion).
pub(crate) fn parse(addr: &Multiaddr) -> Option<(PeerId, Onion3Addr<'static>)> {
    let mut iter = addr.iter();
    let mut relay = None;
    for p in iter.by_ref() {
        match p {
            Protocol::P2pCircuit => break,
            Protocol::P2p(id) => relay = Some(id),
            _ => relay = None,
        }
    }
    let onion = match iter.next()? {
        Protocol::Onion3(onion) => onion.acquire(),
        _ => return None,
    };
    match (iter.next(), iter.next()) {
        (None, _) | (Some(Protocol::P2p(_)), None) => Some((relay?, onion)),
        _ => None,
    }
}

/// The onion addresses among `addrs` (`/onion3/…` alone, or with `/p2p/<peer>`), through each of
/// `relays` (addresses ending in `/p2p/<relay>`), the first relay's first.
#[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))] // browsers only
pub(crate) fn through(addrs: &[Multiaddr], relays: &[Multiaddr]) -> Vec<Multiaddr> {
    let onion = |a: &&Multiaddr| matches!(a.iter().next(), Some(Protocol::Onion3(_)));
    relays
        .iter()
        .flat_map(|relay| addrs.iter().filter(onion).map(move |a| relay.clone().with(Protocol::P2pCircuit).into_iter().chain(a.iter()).collect()))
        .collect()
}

#[cfg(not(target_arch = "wasm32"))]
fn onion_host(onion: &Onion3Addr<'_>) -> String {
    format!("{}.onion", data_encoding::BASE32_NOPAD.encode(onion.hash()).to_ascii_lowercase())
}

// --- Relay ---

#[cfg(not(target_arch = "wasm32"))]
pub(crate) use relay::{serve, Relay};

#[cfg(not(target_arch = "wasm32"))]
mod relay {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use futures::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
    use libp2p::multiaddr::Onion3Addr;
    use libp2p::PeerId;

    use super::{onion_host, Answer, OnionRelayLimits, MULTISTREAM, PROTOCOL, REQUEST_LEN};
    use crate::metering::{Ledger, Terms};
    use crate::{lock, rt, Node, RawStream, Result, Shared, Tor};

    /// How long a peer has to send its request, and the multistream header once the pipe is open.
    const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

    trait Pipe: AsyncRead + AsyncWrite + Send + Unpin {}
    impl<T: AsyncRead + AsyncWrite + Send + Unpin> Pipe for T {}

    /// What a relay serving onion pipes needs.
    pub(crate) struct Relay {
        pub limits: OnionRelayLimits,
        /// Bytes and duration per pipe: the circuit limits.
        pub max_bytes: u64,
        pub max_duration: Duration,
        pub terms: Terms,
        pub tor: Tor,
        /// Tests: connect here over TCP instead (`OnionConfig::pipe_to`).
        pub pipe_to: Option<std::net::SocketAddr>,
        /// How full the pipes are, in percent of the limits, for the load we announce.
        pub fill: Arc<AtomicU8>,
    }

    struct State {
        relay: Relay,
        ledger: Shared<Ledger>,
        relaying: Arc<AtomicBool>,
        counts: Mutex<Counts>,
    }

    #[derive(Default)]
    struct Counts {
        pipes: usize,
        per_peer: HashMap<PeerId, usize>,
        dialing: usize,
    }

    /// A pipe's place in the limits, given back on drop; `dialing` while Tor connects.
    struct Slot<'a> {
        state: &'a State,
        peer: PeerId,
        dialing: bool,
    }

    impl Slot<'_> {
        fn dialed(&mut self) {
            if std::mem::take(&mut self.dialing) {
                self.state.counts().dialing -= 1;
                self.state.update_fill();
            }
        }
    }

    impl Drop for Slot<'_> {
        fn drop(&mut self) {
            self.dialed();
            let mut counts = self.state.counts();
            counts.pipes -= 1;
            if let Some(n) = counts.per_peer.get_mut(&self.peer) {
                *n -= 1;
                if *n == 0 {
                    counts.per_peer.remove(&self.peer);
                }
            }
            drop(counts);
            self.state.update_fill();
        }
    }

    impl State {
        fn counts(&self) -> std::sync::MutexGuard<'_, Counts> {
            self.counts.lock().unwrap_or_else(|e| e.into_inner())
        }

        fn update_fill(&self) {
            let counts = self.counts();
            let share = |n: usize, max: usize| if max == 0 { 1.0 } else { n as f64 / max as f64 };
            let limits = &self.relay.limits;
            let full = share(counts.pipes, limits.max_pipes).max(share(counts.dialing, limits.max_pending_dials));
            self.relay.fill.store((full.min(1.0) * 100.0) as u8, Ordering::Relaxed);
        }

        /// Takes a slot for a pipe of `peer`'s, if it may have one.
        fn admit(&self, peer: PeerId) -> std::result::Result<Slot<'_>, Answer> {
            if !self.relaying.load(Ordering::Relaxed) {
                return Err(Answer::Off);
            }
            if !lock(&self.ledger).may_relay_for(&peer, &self.relay.terms) {
                return Err(Answer::NoCredit);
            }
            let limits = &self.relay.limits;
            let mut counts = self.counts();
            let mine = counts.per_peer.get(&peer).copied().unwrap_or(0);
            if counts.pipes >= limits.max_pipes || mine >= limits.max_pipes_per_peer || counts.dialing >= limits.max_pending_dials {
                return Err(Answer::Full);
            }
            counts.pipes += 1;
            counts.dialing += 1;
            *counts.per_peer.entry(peer).or_default() += 1;
            drop(counts);
            self.update_fill();
            Ok(Slot { state: self, peer, dialing: true })
        }

        async fn connect(&self, onion: &Onion3Addr<'_>) -> std::io::Result<Box<dyn Pipe>> {
            if let Some(addr) = self.relay.pipe_to {
                use tokio_util::compat::TokioAsyncReadCompatExt;
                return Ok(Box::new(tokio::net::TcpStream::connect(addr).await?.compat()));
            }
            // Its own circuits: what it carries for one peer can't be linked to the rest on Tor.
            Ok(Box::new(self.relay.tor.isolated().connect(&onion_host(onion), onion.port()).await?))
        }
    }

    /// Serves [`PROTOCOL`] as a relay, while we relay.
    pub(crate) fn serve(node: &Node, relay: Relay) -> Result<()> {
        let mut incoming = node.accept_raw(PROTOCOL)?;
        let state = Arc::new(State { relay, ledger: node.ledger.clone(), relaying: node.relaying.clone(), counts: Mutex::default() });
        rt::spawn(async move {
            while let Some(stream) = incoming.next().await {
                let state = state.clone();
                rt::spawn(async move {
                    let peer = stream.peer();
                    if let Err(e) = handle(&state, stream).await {
                        tracing::debug!(%peer, error = %e, "onion pipe ended");
                    }
                });
            }
        });
        Ok(())
    }

    async fn handle(state: &State, stream: RawStream) -> std::io::Result<()> {
        let peer = stream.peer();
        let (mut r, mut w) = stream.split();
        let mut request = [0u8; REQUEST_LEN];
        rt::timeout(HANDSHAKE_TIMEOUT, r.read_exact(&mut request)).await.map_err(std::io::Error::other)??;
        let hash: [u8; 35] = request[..35].try_into().expect("35 bytes");
        let onion = Onion3Addr::from((hash, u16::from_be_bytes([request[35], request[36]])));
        let mut slot = match state.admit(peer) {
            Ok(slot) => slot,
            Err(answer) => return refuse(&mut w, peer, answer).await,
        };
        let dialed = rt::timeout(state.relay.limits.dial_timeout, state.connect(&onion)).await;
        slot.dialed();
        let target = match dialed {
            Ok(Ok(target)) => target,
            Ok(Err(e)) => {
                tracing::debug!(%peer, error = %e, "onion pipe: Tor couldn't connect");
                return refuse(&mut w, peer, Answer::Unreachable).await;
            }
            Err(_) => return refuse(&mut w, peer, Answer::Timeout).await,
        };
        w.write_all(&[Answer::Ok as u8]).await?;
        w.flush().await?;
        let mut head = [0u8; MULTISTREAM.len()];
        rt::timeout(HANDSHAKE_TIMEOUT, r.read_exact(&mut head)).await.map_err(std::io::Error::other)??;
        if &head != MULTISTREAM {
            return Err(std::io::Error::other("not libp2p: no multistream-select header"));
        }
        let (mut tr, mut tw) = target.split();
        tw.write_all(&head).await?;
        tw.flush().await?;
        let left = AtomicU64::new(state.relay.max_bytes.saturating_sub(head.len() as u64));
        let ledger = &state.ledger;
        // We count and charge both ways: what the peer sends, and what comes back for it.
        let up = pump(&mut r, &mut tw, &left, |n| lock(ledger).record_relayed(peer, n as u64));
        let down = pump(&mut tr, &mut w, &left, |n| lock(ledger).record_piped_for(peer, n as u64));
        let piped = rt::timeout(state.relay.max_duration, futures::future::try_join(up, down)).await;
        drop(slot);
        piped.map_err(|_| std::io::Error::other("pipe reached its duration limit"))?.map(|_| ())
    }

    async fn refuse(w: &mut (impl AsyncWrite + Unpin), peer: PeerId, answer: Answer) -> std::io::Result<()> {
        tracing::debug!(%peer, ?answer, "refusing an onion pipe");
        w.write_all(&[answer as u8]).await?;
        w.close().await
    }

    /// Copies `from` to `to` (flushing each read's worth) until `from` ends, then closes `to`, out
    /// of the byte budget `left`.
    async fn pump(
        from: &mut (impl AsyncRead + Unpin),
        to: &mut (impl AsyncWrite + Unpin),
        left: &AtomicU64,
        mut copied: impl FnMut(usize),
    ) -> std::io::Result<()> {
        let mut buf = vec![0u8; 16 * 1024];
        loop {
            let n = from.read(&mut buf).await?;
            if n == 0 {
                return to.close().await;
            }
            if left.try_update(Ordering::Relaxed, Ordering::Relaxed, |l| l.checked_sub(n as u64)).is_err() {
                return Err(std::io::Error::other("pipe reached its byte limit"));
            }
            to.write_all(&buf[..n]).await?;
            // Arti buffers writes into cells until flushed: without this a handshake never leaves.
            to.flush().await?;
            copied(n);
        }
    }
}

// --- Client ---

/// How long a client waits for the relay's answer: the relay's own Tor dial gives up after its
/// `dial_timeout` (60 s by default).
const ANSWER_TIMEOUT: Duration = Duration::from_secs(90);

/// Dials onion addresses through a relay (addresses of the form [`parse`] reads). The node
/// gives it its stream control once the swarm exists; dials before that fail.
#[derive(Clone)]
pub(crate) struct Dialer {
    control: Arc<OnceLock<libp2p_stream::Control>>,
    ledger: Shared<Ledger>,
}

impl Dialer {
    pub(crate) fn new(ledger: Shared<Ledger>) -> Self {
        Self { control: Arc::default(), ledger }
    }

    pub(crate) fn start(&self, control: libp2p_stream::Control) {
        let _ = self.control.set(control);
    }
}

impl Transport for Dialer {
    type Output = Piped;
    type Error = io::Error;
    type ListenerUpgrade = Ready<io::Result<Piped>>;
    type Dial = BoxFuture<'static, io::Result<Piped>>;

    fn listen_on(&mut self, _: ListenerId, addr: Multiaddr) -> Result<(), TransportError<io::Error>> {
        Err(TransportError::MultiaddrNotSupported(addr))
    }

    fn remove_listener(&mut self, _: ListenerId) -> bool {
        false
    }

    fn dial(&mut self, addr: Multiaddr, _: DialOpts) -> Result<Self::Dial, TransportError<io::Error>> {
        let Some((relay, onion)) = parse(&addr) else {
            return Err(TransportError::MultiaddrNotSupported(addr));
        };
        let Some(mut control) = self.control.get().cloned() else {
            return Err(TransportError::Other(io::Error::other("the node hasn't started yet")));
        };
        let ledger = self.ledger.clone();
        Ok(Box::pin(async move {
            let mut stream = control.open_stream(relay, StreamProtocol::new(PROTOCOL)).await.map_err(io::Error::other)?;
            let mut request = [0u8; REQUEST_LEN];
            request[..35].copy_from_slice(onion.hash());
            request[35..].copy_from_slice(&onion.port().to_be_bytes());
            stream.write_all(&request).await?;
            stream.flush().await?;
            let mut answer = [0u8];
            rt::timeout(ANSWER_TIMEOUT, stream.read_exact(&mut answer)).await.map_err(io::Error::other)??;
            match Answer::from_byte(answer[0]) {
                Some(Answer::Ok) => Ok(Piped { inner: stream, relay, ledger }),
                answer => Err(io::Error::other(format!("relay {relay} refused the onion pipe: {answer:?}"))),
            }
        }))
    }

    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<TransportEvent<Self::ListenerUpgrade, io::Error>> {
        Poll::Pending
    }
}

/// A pipe's stream, counting what the relay sends us: the relay charges us for those bytes, so we
/// keep the same count and pay it off like other debts.
pub(crate) struct Piped {
    inner: libp2p::Stream,
    relay: PeerId,
    ledger: Shared<Ledger>,
}

impl AsyncRead for Piped {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
        let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(n)) = poll {
            lock(&self.ledger).record_piped_by(self.relay, n as u64);
        }
        poll
    }
}

impl AsyncWrite for Piped {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_close(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ONION: &str = "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd";

    fn onion(port: u16) -> Multiaddr {
        let hash: [u8; 35] = data_encoding::BASE32_NOPAD.decode(ONION.to_ascii_uppercase().as_bytes()).unwrap().try_into().unwrap();
        Multiaddr::empty().with(Protocol::Onion3(Onion3Addr::from((hash, port))))
    }

    #[test]
    fn addresses_through_relays_round_trip() {
        let (relay, peer) = (PeerId::random(), PeerId::random());
        let relay_addr: Multiaddr = format!("/dns4/relay.example/tcp/443/tls/ws/p2p/{relay}").parse().unwrap();
        let clear: Multiaddr = "/ip4/192.0.2.1/tcp/4001".parse().unwrap();
        let with_peer = onion(4001).with(Protocol::P2p(peer));
        let piped = through(&[clear, with_peer.clone(), onion(80)], std::slice::from_ref(&relay_addr));
        assert_eq!(piped.len(), 2, "onion addresses only");
        assert_eq!(piped[0].to_string(), format!("{relay_addr}/p2p-circuit{with_peer}"));
        let (r, o) = parse(&piped[0]).unwrap();
        assert_eq!((r, o.port(), onion_host(&o)), (relay, 4001, format!("{ONION}.onion")));
        assert_eq!(parse(&piped[1]).map(|(r, o)| (r, o.port())), Some((relay, 80)));
    }

    #[test]
    fn other_addresses_dont_parse() {
        let (relay, peer) = (PeerId::random(), PeerId::random());
        for addr in [
            format!("/p2p/{relay}/p2p-circuit/p2p/{peer}"),
            format!("/ip4/192.0.2.1/tcp/1/p2p-circuit{}", onion(1)),
            format!("{}", onion(1)),
            format!("/p2p/{relay}/p2p-circuit{}/p2p/{peer}/p2p/{peer}", onion(1)),
        ] {
            assert_eq!(parse(&addr.parse().unwrap()), None, "{addr}");
        }
    }

    #[test]
    fn answers_round_trip() {
        for answer in [Answer::Ok, Answer::Off, Answer::NoCredit, Answer::Full, Answer::Unreachable, Answer::Timeout] {
            assert_eq!(Answer::from_byte(answer as u8), Some(answer));
        }
        assert_eq!(Answer::from_byte(6), None);
    }
}
