//! Nodes on loopback: direct connection, and a connection through a third node's relay.

use std::time::Duration;

use libp2p_rtc::{Config, Event, IncomingChannels, Keypair, Multiaddr, Node, RelayLimits};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::timeout;

const T: Duration = Duration::from_secs(20);
const FILES: &str = "/test/files/1";

fn config() -> Config {
    let _ = tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).try_init();
    let mut config = Config::new(Keypair::generate_ed25519());
    // Tor never reaches the network in tests.
    let dir = std::env::temp_dir().join("libp2p-rtc-tests").join(config.keypair.public().to_peer_id().to_string());
    config.onion = libp2p_rtc::OnionConfig { offline: true, ..libp2p_rtc::OnionConfig::in_dir(dir) };
    // No router port mappings, LAN discovery, mesh or relaying unless a test asks for them.
    (config.upnp, config.mdns, config.mesh_peers, config.relay) = (false, false, 0, None);
    config.dns = false; // only IP addresses here, and the Nix sandbox has no resolv.conf
    config.listen = vec!["/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap(), "/ip4/127.0.0.1/tcp/0".parse().unwrap()];
    config
}

fn tcp_addr(addrs: &[Multiaddr]) -> Multiaddr {
    addrs.iter().find(|a| a.to_string().contains("/tcp/")).unwrap().clone()
}

/// Waits for the first connection to `peer` and returns whether it's relayed.
async fn connected_to(events: &mut UnboundedReceiver<Event>, peer: libp2p_rtc::PeerId) -> bool {
    loop {
        match timeout(T, events.recv()).await.expect("timed out").expect("node gone") {
            Event::Connected { peer: p, relayed, .. } if p == peer => return relayed,
            _ => {}
        }
    }
}

/// Opens a channel from `a` to `b` and checks messages arrive whole, in order, both ways.
async fn exchange(a: &Node, b: &Node, b_incoming: &mut IncomingChannels) {
    let mut a_ch = timeout(T, a.open_channel(b.peer_id(), FILES)).await.expect("timed out").unwrap();
    let mut b_ch = timeout(T, b_incoming.next()).await.expect("timed out").unwrap();
    assert_eq!(b_ch.protocol(), FILES);
    assert_eq!(b_ch.peer(), a.peer_id());

    // Concurrently: send waits for the receiver to drain its window, like WebRTC's bufferedAmount.
    let big: Vec<u8> = (0..1024 * 1024).map(|i| i as u8).collect();
    let sending = async {
        a_ch.send(b"hello").await.unwrap();
        a_ch.send(&big).await.unwrap();
        a_ch.send(b"").await.unwrap();
    };
    let receiving = async {
        assert_eq!(b_ch.recv().await.unwrap().unwrap(), b"hello");
        assert_eq!(b_ch.recv().await.unwrap().unwrap(), big);
        assert_eq!(b_ch.recv().await.unwrap().unwrap(), b"");
    };
    timeout(T, async { tokio::join!(sending, receiving) }).await.expect("timed out");

    b_ch.send(b"ack").await.unwrap();
    assert_eq!(a_ch.recv().await.unwrap().unwrap(), b"ack");
    a_ch.close().await.unwrap();
    assert_eq!(b_ch.recv().await.unwrap(), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn direct_connection_carries_channels() {
    let (a, mut a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_in = b.accept(FILES).unwrap();

    a.dial(b.peer_id(), b.listen_addrs().await.unwrap()).await.unwrap();
    assert!(!connected_to(&mut a_events, b.peer_id()).await);
    exchange(&a, &b, &mut b_in).await;

    // status(): the direct connection, and the exchange's traffic (3 messages out, 1 in).
    let status = a.status().await.unwrap();
    assert!(status.connections.iter().any(|c| c.peer == b.peer_id() && c.kind == libp2p_rtc::ConnectionKind::Direct));
    let traffic = status.traffic[&b.peer_id()];
    assert!(traffic.sent > 1024 * 1024 && traffic.received >= 4 + 3, "{traffic:?}");
    assert!(status.reservations.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn websocket_connection_carries_channels() {
    // What browsers dial: a node listening on /ws (and Node::listen, added at runtime).
    let (a, mut a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_in = b.accept(FILES).unwrap();
    let ws = timeout(T, b.listen("/ip4/127.0.0.1/tcp/0/ws".parse().unwrap())).await.expect("timed out").unwrap();
    assert!(ws.to_string().ends_with("/ws"), "{ws}");

    a.dial(b.peer_id(), vec![ws]).await.unwrap();
    assert!(!connected_to(&mut a_events, b.peer_id()).await);
    let status = a.status().await.unwrap();
    assert!(status.connections.iter().all(|c| c.peer != b.peer_id() || c.addr.to_string().contains("/ws")));
    exchange(&a, &b, &mut b_in).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn relayed_connection_carries_channels() {
    let mut relay_config = config();
    relay_config.relay = Some(RelayLimits::default());
    relay_config.relay_only_when_reachable = false;
    let (relay, _relay_events) = Node::start(relay_config).await.unwrap();
    // A relay only serves reservations with a confirmed external address; on loopback that's its listen address.
    let relay_addr = tcp_addr(&relay.listen_addrs().await.unwrap());
    relay.add_external_addr(relay_addr.iter().take(2).collect()).await.unwrap();

    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_in = b.accept(FILES).unwrap();
    let circuit = timeout(T, b.reserve(relay_addr)).await.expect("timed out").unwrap();
    assert!(circuit.to_string().ends_with(&format!("/p2p-circuit/p2p/{}", b.peer_id())));

    let (a, mut a_events) = Node::start(config()).await.unwrap();
    timeout(T, a.dial(b.peer_id(), vec![circuit])).await.expect("timed out").unwrap();
    assert!(connected_to(&mut a_events, b.peer_id()).await, "first connection to B goes through the relay");
    assert_eq!(b.status().await.unwrap().reservations, vec![relay.peer_id()]);
    // On loopback DCUtR always succeeds; it closes the relayed connection, so open channels after.
    loop {
        match timeout(T, a_events.recv()).await.expect("timed out").unwrap() {
            Event::HolePunched { peer } if peer == b.peer_id() => break,
            Event::HolePunchFailed { peer, error } if peer == b.peer_id() => panic!("hole punch failed: {error}"),
            _ => {}
        }
    }
    exchange(&a, &b, &mut b_in).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn relays_keep_serving_an_address_whose_peers_retry_unreachable_ones() {
    // libp2p's default limit (per IP: 60, then one a minute, refusals counted) shut everyone behind
    // an address out once one peer there kept retrying peers without a reservation.
    let mut relay_config = config();
    relay_config.relay = Some(RelayLimits::default());
    relay_config.relay_only_when_reachable = false;
    let (relay, _relay_events) = Node::start(relay_config).await.unwrap();
    let relay_addr = tcp_addr(&relay.listen_addrs().await.unwrap());
    relay.add_external_addr(relay_addr.iter().take(2).collect()).await.unwrap();

    let (b, _b_events) = Node::start(config()).await.unwrap();
    let circuit = timeout(T, b.reserve(relay_addr.clone())).await.expect("timed out").unwrap();

    // Three peers on this address (loopback), each below its own limit, 75 refusals together.
    for _ in 0..3 {
        let (retrying, _events) = Node::start(config()).await.unwrap();
        for _ in 0..25 {
            let ghost = Keypair::generate_ed25519().public().to_peer_id();
            let addr = relay_addr.clone().with(libp2p::multiaddr::Protocol::P2pCircuit).with(libp2p::multiaddr::Protocol::P2p(ghost));
            assert!(timeout(T, retrying.dial(ghost, vec![addr])).await.expect("timed out").is_err());
        }
    }

    let (a, _a_events) = Node::start(config()).await.unwrap();
    timeout(T, a.dial(b.peer_id(), vec![circuit])).await.expect("timed out").expect("the relay still carries circuits from this address");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_dial_is_not_repeated_on_the_same_addresses_at_once() {
    let (relay, _relay_events) = Node::start(config()).await.unwrap();
    let relay_addr = tcp_addr(&relay.listen_addrs().await.unwrap());
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let ghost = Keypair::generate_ed25519().public().to_peer_id();
    let via_relay = relay_addr.clone().with(libp2p::multiaddr::Protocol::P2pCircuit).with(libp2p::multiaddr::Protocol::P2p(ghost));

    let first = timeout(T, a.dial(ghost, vec![via_relay.clone()])).await.expect("timed out").unwrap_err().to_string();
    assert!(!first.contains("not retried"), "{first}");
    // The same address again: the earlier failure, without dialling.
    let again = timeout(T, a.dial(ghost, vec![via_relay.clone()])).await.expect("timed out").unwrap_err().to_string();
    assert!(again.contains("not retried"), "{again}");
    // A new address (say, from a fresh hint) is dialled.
    let elsewhere: Multiaddr = format!("/ip4/127.0.0.1/tcp/9/p2p/{ghost}").parse().unwrap();
    let fresh = timeout(T, a.dial(ghost, vec![via_relay, elsewhere])).await.expect("timed out").unwrap_err().to_string();
    assert!(!fresh.contains("not retried"), "{fresh}");
}

#[tokio::test(flavor = "multi_thread")]
async fn probes_measure_direct_and_relayed_paths() {
    use libp2p_rtc::probe::{Failure, Path};
    let mut relay_config = config();
    relay_config.relay = Some(RelayLimits::default());
    relay_config.relay_only_when_reachable = false;
    let (relay, _relay_events) = Node::start(relay_config).await.unwrap();
    let relay_addr = tcp_addr(&relay.listen_addrs().await.unwrap());
    relay.add_external_addr(relay_addr.iter().take(2).collect()).await.unwrap();
    let (buddy, _buddy_events) = Node::start(config()).await.unwrap();
    let circuit = timeout(T, buddy.reserve(relay_addr)).await.expect("timed out").unwrap();

    // Direct.
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let probe = a.probe(buddy.peer_id(), buddy.listen_addrs().await.unwrap()).await;
    assert_eq!(probe.error, None, "{probe:?}");
    assert_eq!(probe.path, Some(Path::Direct));
    assert!(probe.connect_ms.is_some() && probe.rtt_median_ms.unwrap() < 1000.0 && probe.loss == Some(0.0), "{probe:?}");
    assert!(probe.throughput_kbps.unwrap() > 0);
    // The buddy takes one probe per peer every few minutes.
    assert_eq!(a.probe(buddy.peer_id(), vec![]).await.error, Some(Failure::Refused));

    // Through the relay (on loopback, DCUtR then punches a direct path).
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let probe = b.probe(buddy.peer_id(), vec![circuit]).await;
    assert_eq!(probe.error, None, "{probe:?}");
    assert!(matches!(probe.path, Some(Path::Relayed | Path::Punched)), "{probe:?}");
    assert_eq!(probe.relay, Some(relay.peer_id().to_string()));

    // Targets: peers we know but aren't connected to.
    let (targets, _nat) = b.probe_targets().await.unwrap();
    assert!(targets.iter().all(|(p, _)| *p != buddy.peer_id() && *p != b.peer_id()), "{targets:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn dialling_a_connected_peer_returns_at_once() {
    // As a channel resuming after hole punching does: the peer is connected (directly), and the
    // addresses we know for it name relays that don't answer. Warming those up first took 10 s
    // per relay, so the resumed call stayed silent.
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    a.dial(b.peer_id(), b.listen_addrs().await.unwrap()).await.unwrap();
    // Accepts TCP connections and never says a word: dials to it hang until they time out.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let silent_relay = Keypair::generate_ed25519().public().to_peer_id();
    let circuit: Multiaddr =
        format!("/ip4/127.0.0.1/tcp/{}/p2p/{silent_relay}/p2p-circuit/p2p/{}", silent.local_addr().unwrap().port(), b.peer_id()).parse().unwrap();
    let started = std::time::Instant::now();
    timeout(T, a.dial(b.peer_id(), vec![circuit])).await.expect("timed out").unwrap();
    assert!(started.elapsed() < Duration::from_secs(2), "took {:?}", started.elapsed());
}

#[tokio::test(flavor = "multi_thread")]
async fn split_channels_send_and_receive_concurrently() {
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_in = b.accept(FILES).unwrap();
    a.dial(b.peer_id(), b.listen_addrs().await.unwrap()).await.unwrap();
    let (a_read, mut a_write) = a.open_channel(b.peer_id(), FILES).await.unwrap().split();
    let (b_read, mut b_write) = timeout(T, b_in.next()).await.unwrap().unwrap().split();

    // Both sides send 2 MiB at once while reading: with one half each this would deadlock.
    let chunk = vec![9u8; 256 * 1024];
    let (c1, c2) = (chunk.clone(), chunk.clone());
    let a_send = tokio::spawn(async move {
        for _ in 0..8 {
            a_write.send(&c1).await.unwrap();
        }
        a_write.close().await.unwrap();
    });
    let b_send = tokio::spawn(async move {
        for _ in 0..8 {
            b_write.send(&c2).await.unwrap();
        }
        b_write.close().await.unwrap();
    });
    let count = |mut r: libp2p_rtc::ChannelReader| async move {
        let mut n = 0;
        while let Some(m) = r.recv().await.unwrap() {
            n += m.len();
        }
        n
    };
    let (got_a, got_b) = timeout(T, async { tokio::join!(count(a_read), count(b_read)) }).await.unwrap();
    assert_eq!((got_a, got_b), (8 * chunk.len(), 8 * chunk.len()));
    a_send.await.unwrap();
    b_send.await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn relays_announce_themselves_across_the_network() {
    let limits = RelayLimits { max_circuits: 1024, ..RelayLimits::default() };
    let mut relay_config = config();
    relay_config.relay = Some(limits.clone());
    relay_config.relay_only_when_reachable = false;
    let (relay, _relay_events) = Node::start(relay_config).await.unwrap();
    let relay_addr = tcp_addr(&relay.listen_addrs().await.unwrap());
    relay.add_external_addr(relay_addr.iter().take(2).collect()).await.unwrap();

    // B only knows A; A then connects to the relay, which announces itself to the newcomer, and
    // A forwards the announcement to B.
    let (a, mut a_events) = Node::start(config()).await.unwrap();
    let (b, mut b_events) = Node::start(config()).await.unwrap();
    b.dial(a.peer_id(), a.listen_addrs().await.unwrap()).await.unwrap();
    a.dial(relay.peer_id(), vec![relay_addr.clone()]).await.unwrap();

    for events in [&mut a_events, &mut b_events] {
        let announced = loop {
            if let Event::RelayAnnounced(r) = timeout(T, events.recv()).await.expect("timed out").unwrap() {
                break r;
            }
        };
        assert_eq!(announced.relay, relay.peer_id());
        assert_eq!(announced.addrs, vec![relay_addr.clone()]);
        assert_eq!(announced.limits, limits);
    }
    let relays = b.status().await.unwrap().relays;
    assert_eq!(relays.len(), 1);
    assert_eq!(relays[0].relay, relay.peer_id());
}

#[tokio::test(flavor = "multi_thread")]
async fn protocols_are_registered_once_and_negotiated() {
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let b_in = b.accept(FILES).unwrap();
    assert!(matches!(b.accept(FILES), Err(libp2p_rtc::Error::ProtocolTaken(_))));
    assert!(matches!(b.accept_raw(FILES), Err(libp2p_rtc::Error::ProtocolTaken(_))));
    assert!(matches!(b.accept("no-slash"), Err(libp2p_rtc::Error::BadProtocol(_))));
    drop(b_in);
    let _b_in = b.accept(FILES).expect("dropping the handle frees the protocol");

    a.dial(b.peer_id(), b.listen_addrs().await.unwrap()).await.unwrap();
    let unknown = timeout(T, a.open_channel(b.peer_id(), "/test/unknown/1")).await.expect("timed out");
    assert!(matches!(unknown, Err(libp2p_rtc::Error::UnsupportedProtocol(_))), "{:?}", unknown.err());
}

#[tokio::test(flavor = "multi_thread")]
async fn raw_streams_carry_bytes_as_they_are() {
    use futures::{AsyncReadExt, AsyncWriteExt};
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_in = b.accept_raw("/test/raw/1").unwrap();
    a.dial(b.peer_id(), b.listen_addrs().await.unwrap()).await.unwrap();

    let mut a_stream = timeout(T, a.open_raw(b.peer_id(), "/test/raw/1")).await.unwrap().unwrap();
    a_stream.write_all(b"no framing here").await.unwrap();
    a_stream.close().await.unwrap();
    let mut b_stream = timeout(T, b_in.next()).await.unwrap().unwrap();
    assert_eq!(b_stream.peer(), a.peer_id());
    let mut got = Vec::new();
    timeout(T, b_stream.read_to_end(&mut got)).await.unwrap().unwrap();
    assert_eq!(got, b"no framing here");
    assert!(a.status().await.unwrap().traffic[&b.peer_id()].sent >= 15);
}

/// A raw stream dropped before it's closed is cut off, not ended: the peer reads an error, never a
/// clean end of half the bytes. On QUIC and on TCP (yamux) alike (vendor/libp2p-quic/PATCHED.md).
/// Found by the chaos lab (plans/chaos-net.md).
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_raw_stream_is_an_error_for_the_peer() {
    use futures::{AsyncReadExt, AsyncWriteExt};
    for transport in ["/quic-v1", "/tcp/"] {
        let (a, _a_events) = Node::start(config()).await.unwrap();
        let (b, _b_events) = Node::start(config()).await.unwrap();
        let mut b_in = b.accept_raw("/test/raw/1").unwrap();
        let addrs: Vec<Multiaddr> = b.listen_addrs().await.unwrap().into_iter().filter(|a| a.to_string().contains(transport)).collect();
        a.dial(b.peer_id(), addrs).await.unwrap();

        let mut a_stream = timeout(T, a.open_raw(b.peer_id(), "/test/raw/1")).await.unwrap().unwrap();
        a_stream.write_all(b"the first half").await.unwrap();
        a_stream.flush().await.unwrap();
        let mut b_stream = timeout(T, b_in.next()).await.unwrap().unwrap();
        let mut first = [0u8; 14];
        timeout(T, b_stream.read_exact(&mut first)).await.unwrap().unwrap();
        drop(a_stream);
        let mut rest = Vec::new();
        let end = timeout(T, b_stream.read_to_end(&mut rest)).await.unwrap();
        assert!(end.is_err(), "{transport}: a clean end ({end:?}) after {} bytes of an abandoned stream", rest.len());

        // The connection going away under an open stream is no clean end either.
        let mut a_stream = timeout(T, a.open_raw(b.peer_id(), "/test/raw/1")).await.unwrap().unwrap();
        a_stream.write_all(b"the first half").await.unwrap();
        a_stream.flush().await.unwrap();
        let mut b_stream = timeout(T, b_in.next()).await.unwrap().unwrap();
        timeout(T, b_stream.read_exact(&mut first)).await.unwrap().unwrap();
        a.disconnect(b.peer_id()).await.unwrap();
        let end = timeout(T, b_stream.read_to_end(&mut rest)).await.unwrap();
        assert!(end.is_err(), "{transport}: a clean end ({end:?}) when the connection closed");
        drop(a_stream);
    }
}

/// Resuming doesn't hand the sender credit for messages the peer's app hasn't read: however often
/// the channel resumes, the reader holds at most a window. Found by the chaos lab
/// (plans/chaos-net.md): each resume let the sender push another window on top.
#[tokio::test(flavor = "multi_thread")]
async fn resuming_never_lets_the_peer_send_past_the_window() {
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_in = b.accept(FILES).unwrap();
    a.dial(b.peer_id(), b.listen_addrs().await.unwrap()).await.unwrap();
    let mut a_ch = a.open_channel(b.peer_id(), FILES).await.unwrap();
    let mut b_ch = timeout(T, b_in.next()).await.unwrap().unwrap();
    let sending = tokio::spawn(async move {
        for i in 0u32..64 {
            a_ch.send(&i.to_be_bytes()).await.unwrap();
        }
        a_ch
    });
    // B's app reads nothing while the connection breaks, again and again.
    for _ in 0..4 {
        tokio::time::sleep(Duration::from_millis(500)).await;
        a.disconnect(b.peer_id()).await.unwrap();
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    let unread = b.flow().channels.iter().map(|c| c.unread).max().unwrap();
    assert!(unread <= 2 * libp2p_rtc::WINDOW as u64 + 1, "B holds {unread} unread frames");
    // Everything still arrives, once and in order.
    for i in 0u32..64 {
        assert_eq!(timeout(T, b_ch.recv()).await.unwrap().unwrap().unwrap(), i.to_be_bytes(), "message {i}");
    }
    let mut a_ch = timeout(T, sending).await.unwrap().unwrap();
    a_ch.close().await.unwrap();
    assert_eq!(timeout(T, b_ch.recv()).await.unwrap().unwrap(), None);
}

/// A channel that already ended on the acceptor can't be resumed into a new one: the opener's
/// HELLO says 0 frames read when it only ever sent, which is what opening a channel says too.
/// Found by the chaos lab (plans/chaos-net.md): the acceptor's app got a new channel that began
/// mid-stream.
#[tokio::test(flavor = "multi_thread")]
async fn resuming_a_channel_the_acceptor_ended_is_reset() {
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_in = b.accept(FILES).unwrap();
    a.dial(b.peer_id(), b.listen_addrs().await.unwrap()).await.unwrap();
    let mut a_ch = a.open_channel(b.peer_id(), FILES).await.unwrap();
    let mut a_state = a_ch.state();
    let mut b_ch = timeout(T, b_in.next()).await.unwrap().unwrap();
    a_ch.send(b"one").await.unwrap();
    assert_eq!(timeout(T, b_ch.recv()).await.unwrap().unwrap().unwrap(), b"one");
    // B gives up on the channel while the connection is down: A never hears of it.
    let mut b_state = b_ch.state();
    b.disconnect(a.peer_id()).await.unwrap();
    timeout(T, b_state.wait_for(|s| *s == libp2p_rtc::ChannelState::Stalled)).await.unwrap().unwrap();
    b_ch.reset();
    let end = timeout(T, a_state.wait_for(|s| matches!(s, libp2p_rtc::ChannelState::Closed(_)))).await.expect("A's channel never ended").unwrap().clone();
    assert_eq!(end, libp2p_rtc::ChannelState::Closed(Some(libp2p_rtc::CloseReason::Reset)));
    assert!(timeout(Duration::from_secs(1), b_in.next()).await.is_err(), "B's app got A's resumed channel as a new one");
}

/// A node that restarted (without saying goodbye) has forgotten every channel: resuming one there
/// is reset, even when the opener has read nothing. RESUME, unlike HELLO, never opens a channel.
#[tokio::test(flavor = "multi_thread")]
async fn resuming_into_a_restarted_node_is_reset() {
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let mut b_config = config();
    b_config.listen = vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()];
    let (b_key, b_dir) = (b_config.keypair.clone(), b_config.onion.clone());
    let (b, _b_events) = Node::start(b_config).await.unwrap();
    let mut b_in = b.accept(FILES).unwrap();
    let b_addrs = b.listen_addrs().await.unwrap();
    a.dial(b.peer_id(), b_addrs.clone()).await.unwrap();
    let mut a_ch = a.open_channel(b.peer_id(), FILES).await.unwrap();
    let mut a_state = a_ch.state();
    let mut b_ch = timeout(T, b_in.next()).await.unwrap().unwrap();
    a_ch.send(b"one").await.unwrap();
    assert_eq!(timeout(T, b_ch.recv()).await.unwrap().unwrap().unwrap(), b"one");
    // B goes away while the connection is down, so A isn't told, and comes back as it was.
    let mut b_state = b_ch.state();
    b.disconnect(a.peer_id()).await.unwrap();
    timeout(T, b_state.wait_for(|s| *s == libp2p_rtc::ChannelState::Stalled)).await.unwrap().unwrap();
    b.shutdown().await;
    drop((b_ch, b_in));
    let listen: Vec<Multiaddr> = b_addrs.iter().map(|a| a.iter().filter(|p| !matches!(p, libp2p::multiaddr::Protocol::P2p(_))).collect()).collect();
    let (b, _b_events) = timeout(T, async {
        loop {
            let mut b_config = config();
            (b_config.keypair, b_config.onion, b_config.listen) = (b_key.clone(), b_dir.clone(), listen.clone());
            match Node::start(b_config).await {
                Ok(started) => break started,
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await, // the port is still taken
            }
        }
    })
    .await
    .expect("B never came back");
    let mut b_in = b.accept(FILES).unwrap();
    let end = timeout(T, a_state.wait_for(|s| matches!(s, libp2p_rtc::ChannelState::Closed(_)))).await.expect("A's channel never ended").unwrap().clone();
    assert_eq!(end, libp2p_rtc::ChannelState::Closed(Some(libp2p_rtc::CloseReason::Reset)));
    assert!(timeout(Duration::from_secs(1), b_in.next()).await.is_err(), "the restarted B got A's resumed channel as a new one");
}

/// A node from before RESUME can't read it and drops the stream: the opener resumes with HELLO.
#[tokio::test(flavor = "multi_thread")]
async fn resuming_falls_back_to_hello_for_older_nodes() {
    use futures::{AsyncReadExt, AsyncWriteExt};
    async fn frame(s: &mut libp2p_rtc::RawStream) -> (u8, Vec<u8>) {
        let mut header = [0u8; 5];
        s.read_exact(&mut header).await.unwrap();
        let mut body = vec![0u8; u32::from_be_bytes(header[1..].try_into().unwrap()) as usize];
        s.read_exact(&mut body).await.unwrap();
        (header[0], body)
    }
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    // B is an acceptor from before RESUME, frame by frame.
    let mut b_in = b.accept_raw(FILES).unwrap();
    a.dial(b.peer_id(), b.listen_addrs().await.unwrap()).await.unwrap();
    let old_acceptor = tokio::spawn(async move {
        let mut kinds = Vec::new();
        loop {
            let mut s = b_in.next().await.unwrap();
            let (kind, body) = frame(&mut s).await;
            kinds.push(kind);
            if kind != 0 {
                continue; // dropped: an old node can't decode it
            }
            let hello = [&[0u8][..], &24u32.to_be_bytes(), &body[..16], &0u64.to_be_bytes()].concat();
            s.write_all(&hello).await.unwrap();
            s.flush().await.unwrap();
            let (kind, data) = loop {
                match frame(&mut s).await {
                    (2, _) => {} // ACKs
                    other => break other,
                }
            };
            assert_eq!((kind, &data[..]), (1, &b"one"[..]));
            if kinds.len() > 1 {
                return (kinds, s);
            }
        }
    });
    let mut a_ch = a.open_channel(b.peer_id(), FILES).await.unwrap();
    a_ch.send(b"one").await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    a.disconnect(b.peer_id()).await.unwrap();
    // B never acknowledged "one": it comes again on the resumed stream.
    let (kinds, _s) = timeout(T, old_acceptor).await.expect("A never resumed with HELLO").unwrap();
    assert_eq!(kinds, [0, 7, 0], "open, RESUME (dropped), then HELLO");
}

/// Two current nodes negotiate v2 of the channel protocol, where frame types a node doesn't know
/// are skipped, not an error: later versions can add frames without breaking it.
#[tokio::test(flavor = "multi_thread")]
async fn channels_negotiate_v2_and_skip_frames_they_dont_know() {
    use futures::{AsyncReadExt, AsyncWriteExt};
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    // B: a v2 acceptor frame by frame, on the name only v2 nodes offer.
    let mut b_in = b.accept_raw(&format!("{FILES}+rtc/2")).unwrap();
    a.dial(b.peer_id(), b.listen_addrs().await.unwrap()).await.unwrap();
    let acceptor = tokio::spawn(async move {
        let mut s = b_in.next().await.unwrap();
        let mut header = [0u8; 5];
        s.read_exact(&mut header).await.unwrap();
        let mut body = vec![0u8; u32::from_be_bytes(header[1..].try_into().unwrap()) as usize];
        s.read_exact(&mut body).await.unwrap();
        assert_eq!(header[0], 0, "HELLO first");
        let hello = [&[0u8][..], &24u32.to_be_bytes(), &body[..16], &0u64.to_be_bytes()].concat();
        let unknown = [&[200u8][..], &3u32.to_be_bytes(), b"new"].concat();
        let data = [&[1u8][..], &1u32.to_be_bytes(), b"x"].concat();
        s.write_all(&[hello, unknown, data].concat()).await.unwrap();
        s.flush().await.unwrap();
        s
    });
    let mut a_ch = a.open_channel(b.peer_id(), FILES).await.unwrap();
    let _s = timeout(T, acceptor).await.unwrap().unwrap();
    assert_eq!(timeout(T, a_ch.recv()).await.unwrap().unwrap().unwrap(), b"x");
}

/// A v2 peer understands RESUME: one that drops the stream unanswered is asked again with RESUME,
/// never with the HELLO that v1 nodes from before RESUME need.
#[tokio::test(flavor = "multi_thread")]
async fn a_v2_resume_never_falls_back_to_hello() {
    use futures::{AsyncReadExt, AsyncWriteExt};
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_in = b.accept_raw(&format!("{FILES}+rtc/2")).unwrap();
    a.dial(b.peer_id(), b.listen_addrs().await.unwrap()).await.unwrap();
    let acceptor = tokio::spawn(async move {
        let mut kinds = Vec::new();
        let mut open = None;
        while kinds.len() < 3 {
            let mut s = b_in.next().await.unwrap();
            let mut header = [0u8; 5];
            s.read_exact(&mut header).await.unwrap();
            let mut body = vec![0u8; u32::from_be_bytes(header[1..].try_into().unwrap()) as usize];
            s.read_exact(&mut body).await.unwrap();
            kinds.push(header[0]);
            if header[0] == 0 {
                let hello = [&[0u8][..], &24u32.to_be_bytes(), &body[..16], &0u64.to_be_bytes()].concat();
                s.write_all(&hello).await.unwrap();
                s.flush().await.unwrap();
                open = Some(s); // dropped streams after this one: no answer
            }
        }
        drop(open);
        kinds
    });
    let _a_ch = a.open_channel(b.peer_id(), FILES).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    a.disconnect(b.peer_id()).await.unwrap();
    let kinds = timeout(Duration::from_secs(30), acceptor).await.expect("A stopped resuming").unwrap();
    assert_eq!(kinds, [0, 7, 7], "open, then RESUME again and again");
}

/// A v2 channel's stream that goes silent stalls the channel, even on a connection that's fine
/// (it answers pings): KEEPALIVE every 5 s, and 30 s of silence is a dead stream.
#[tokio::test(flavor = "multi_thread")]
async fn a_v2_channel_whose_peer_goes_silent_stalls() {
    use futures::{AsyncReadExt, AsyncWriteExt};
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_in = b.accept_raw(&format!("{FILES}+rtc/2")).unwrap();
    a.dial(b.peer_id(), b.listen_addrs().await.unwrap()).await.unwrap();
    let acceptor = tokio::spawn(async move {
        let mut s = b_in.next().await.unwrap();
        let mut kinds = Vec::new();
        let started = std::time::Instant::now();
        // Answer HELLO, then only read: B's app is there, its side of the stream silent.
        while started.elapsed() < Duration::from_secs(12) {
            let mut header = [0u8; 5];
            s.read_exact(&mut header).await.unwrap();
            let mut body = vec![0u8; u32::from_be_bytes(header[1..].try_into().unwrap()) as usize];
            s.read_exact(&mut body).await.unwrap();
            if header[0] == 0 {
                let hello = [&[0u8][..], &24u32.to_be_bytes(), &body[..16], &0u64.to_be_bytes()].concat();
                s.write_all(&hello).await.unwrap();
                s.flush().await.unwrap();
            }
            kinds.push(header[0]);
        }
        (kinds, s)
    });
    let a_ch = a.open_channel(b.peer_id(), FILES).await.unwrap();
    let mut a_state = a_ch.state();
    let opened = std::time::Instant::now();
    let (kinds, _s) = timeout(T, acceptor).await.unwrap().unwrap();
    assert!(kinds.iter().filter(|k| **k == 8).count() >= 2, "A sent no KEEPALIVE: {kinds:?}");
    timeout(Duration::from_secs(40), a_state.wait_for(|s| *s == libp2p_rtc::ChannelState::Stalled))
        .await
        .expect("A's channel never noticed the peer went silent")
        .unwrap();
    assert!(opened.elapsed() >= Duration::from_secs(25), "stalled before the silence was long enough");
}

/// A connection that goes quiet without closing (the peer gone over Tor, a path silently dropped)
/// is closed once it stops answering pings, so its channels stall and can resume instead of
/// waiting on it forever. Found by the chaos lab (plans/chaos-net.md).
#[tokio::test(flavor = "multi_thread")]
async fn a_connection_that_goes_quiet_is_closed_and_its_channels_stall() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_in = b.accept(FILES).unwrap();
    let b_tcp: std::net::SocketAddr = b
        .listen_addrs()
        .await
        .unwrap()
        .iter()
        .find_map(|addr| {
            let mut it = addr.iter();
            match (it.next(), it.next()) {
                (Some(libp2p::multiaddr::Protocol::Ip4(ip)), Some(libp2p::multiaddr::Protocol::Tcp(port))) => Some((ip, port).into()),
                _ => None,
            }
        })
        .unwrap();
    // A TCP proxy between them that, once frozen, forwards nothing but keeps both sockets open.
    let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr: Multiaddr = format!("/ip4/127.0.0.1/tcp/{}", proxy.local_addr().unwrap().port()).parse().unwrap();
    let (freeze, frozen) = tokio::sync::watch::channel(false);
    async fn pipe(mut from: tokio::net::tcp::OwnedReadHalf, mut to: tokio::net::tcp::OwnedWriteHalf, mut frozen: tokio::sync::watch::Receiver<bool>) {
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            tokio::select! {
                // Frozen: hold both halves open and forward nothing, ever.
                _ = frozen.changed() => std::future::pending::<()>().await,
                n = from.read(&mut buf) => match n {
                    Ok(0) | Err(_) => return,
                    Ok(n) => if to.write_all(&buf[..n]).await.is_err() { return },
                },
            }
        }
    }
    tokio::spawn(async move {
        let (inbound, _) = proxy.accept().await.unwrap();
        let outbound = tokio::net::TcpStream::connect(b_tcp).await.unwrap();
        let ((in_r, in_w), (out_r, out_w)) = (inbound.into_split(), outbound.into_split());
        tokio::spawn(pipe(in_r, out_w, frozen.clone()));
        tokio::spawn(pipe(out_r, in_w, frozen));
    });
    a.dial(b.peer_id(), vec![proxy_addr]).await.unwrap();
    let mut a_ch = a.open_channel(b.peer_id(), FILES).await.unwrap();
    let mut a_state = a_ch.state();
    let mut b_ch = timeout(T, b_in.next()).await.unwrap().unwrap();
    a_ch.send(b"one").await.unwrap();
    assert_eq!(timeout(T, b_ch.recv()).await.unwrap().unwrap().unwrap(), b"one");
    // Raw streams B drains, so that once frozen A's writes fill the sockets: closing the connection
    // then never finishes (yamux can't flush its GoAway), as over a Tor stream gone dead.
    let mut b_raw = b.accept_raw("/test/fill/1").unwrap();
    tokio::spawn(async move {
        while let Some(mut s) = b_raw.next().await {
            tokio::spawn(async move { while futures::AsyncReadExt::read(&mut s, &mut [0u8; 65536]).await.is_ok_and(|n| n > 0) {} });
        }
    });
    for _ in 0..64 {
        let mut s = a.open_raw(b.peer_id(), "/test/fill/1").await.unwrap();
        tokio::spawn(async move { while futures::AsyncWriteExt::write_all(&mut s, &[0u8; 65536]).await.is_ok() {} });
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    freeze.send(true).unwrap();
    timeout(Duration::from_secs(120), a_state.wait_for(|s| *s != libp2p_rtc::ChannelState::Open))
        .await
        .expect("A's channel never noticed its connection went quiet")
        .unwrap();
    // And it resumes as soon as B is reachable another way.
    a.dial(b.peer_id(), b.listen_addrs().await.unwrap()).await.unwrap();
    a_ch.send(b"two").await.unwrap();
    // The resume already under way may first spend up to 20 s looking B up.
    assert_eq!(timeout(Duration::from_secs(60), b_ch.recv()).await.expect("the channel never resumed").unwrap().unwrap(), b"two");
}

/// Two dials to one peer at once: the one that fails must not fail the other.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_dial_does_not_fail_another_in_flight() {
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let refused: Multiaddr = "/ip4/127.0.0.1/tcp/1".parse().unwrap();
    let (bad, good) = tokio::join!(a.dial(b.peer_id(), vec![refused]), a.dial(b.peer_id(), b.listen_addrs().await.unwrap()));
    assert!(bad.is_err());
    good.expect("the good dial was failed with the refused one");
}

#[tokio::test(flavor = "multi_thread")]
async fn channels_resume_after_the_connection_breaks() {
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_in = b.accept(FILES).unwrap();
    a.dial(b.peer_id(), b.listen_addrs().await.unwrap()).await.unwrap();
    let (mut a_read, mut a_write) = a.open_channel(b.peer_id(), FILES).await.unwrap().split();
    let mut b_ch = timeout(T, b_in.next()).await.unwrap().unwrap();
    let mut a_state = a_write.state();

    // B echoes everything; A sends 200 numbered messages and kills the connection halfway.
    let echo = tokio::spawn(async move {
        while let Some(m) = b_ch.recv().await.unwrap() {
            b_ch.send(&m).await.unwrap();
        }
        b_ch.close().await.unwrap();
    });
    let sending = async {
        for i in 0u32..200 {
            a_write.send(&i.to_be_bytes()).await.unwrap();
            if i == 100 {
                a.disconnect(b.peer_id()).await.unwrap();
            }
        }
        a_write.close().await.unwrap();
    };
    let receiving = async {
        for i in 0u32..200 {
            assert_eq!(a_read.recv().await.unwrap().unwrap(), i.to_be_bytes(), "message {i}");
        }
        assert_eq!(a_read.recv().await.unwrap(), None);
    };
    // Messages 101..200 are sent after the disconnect, so getting all of them in order means the
    // channel resumed. (Watching for `Stalled` races: on loopback it can be over before we look.)
    timeout(T, async { tokio::join!(sending, receiving) }).await.expect("timed out");
    timeout(T, echo).await.unwrap().unwrap();
    let end = timeout(T, a_state.wait_for(|s| matches!(s, libp2p_rtc::ChannelState::Closed(_)))).await.unwrap().unwrap().clone();
    assert_eq!(end, libp2p_rtc::ChannelState::Closed(None));
}

#[tokio::test(flavor = "multi_thread")]
async fn unread_bytes_are_bounded_as_well_as_messages() {
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_in = b.accept(FILES).unwrap();
    a.dial(b.peer_id(), b.listen_addrs().await.unwrap()).await.unwrap();
    let a_ch = a.open_channel(b.peer_id(), FILES).await.unwrap();
    let mut b_ch = timeout(T, b_in.next()).await.unwrap().unwrap();
    let (_, mut a_write) = a_ch.split();

    // B doesn't read: 1 MiB messages fill WINDOW_BYTES long before WINDOW messages.
    let mib = vec![1u8; 1024 * 1024];
    let mut sent = 0;
    while a_write.try_send(&mib).unwrap() {
        sent += 1;
    }
    assert_eq!(sent, libp2p_rtc::WINDOW_BYTES / mib.len());
    // Reading half of it acknowledges it, and makes room again.
    for _ in 0..sent / 2 {
        timeout(T, b_ch.recv()).await.unwrap().unwrap().unwrap();
    }
    timeout(T, a_write.send(&mib)).await.expect("room again").unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_peer_that_sends_past_the_window_is_reset() {
    use futures::AsyncWriteExt;
    use libp2p_rtc::{ChannelState, CloseReason};
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_in = b.accept(FILES).unwrap();
    a.dial(b.peer_id(), b.listen_addrs().await.unwrap()).await.unwrap();

    // A speaks the wire format by hand and ignores the window: HELLO, then 40 messages while B
    // reads none (16, a SKIP before each and FIN are the most an honest sender has in flight).
    let mut a_stream = timeout(T, a.open_raw(b.peer_id(), FILES)).await.unwrap().unwrap();
    let mut bytes = vec![0, 0, 0, 0, 24];
    bytes.extend_from_slice(&[7; 24][..16]);
    bytes.extend_from_slice(&0u64.to_be_bytes());
    for i in 0..40u8 {
        bytes.extend_from_slice(&[1, 0, 0, 0, 1, i]);
    }
    a_stream.write_all(&bytes).await.unwrap();
    a_stream.flush().await.unwrap();

    let b_ch = timeout(T, b_in.next()).await.unwrap().unwrap();
    let end = timeout(T, b_ch.state().wait_for(|s| matches!(s, ChannelState::Closed(_)))).await.unwrap().unwrap().clone();
    assert!(matches!(end, ChannelState::Closed(Some(CloseReason::Protocol(_)))), "{end:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn peers_learn_that_a_node_shuts_down_or_restarts() {
    use libp2p_rtc::{CloseReason, Error};
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_in = b.accept(FILES).unwrap();
    for restarting in [true, false] {
        let (a, _a_events) = Node::start(config()).await.unwrap();
        a.dial(b.peer_id(), b.listen_addrs().await.unwrap()).await.unwrap();
        let _a_ch = a.open_channel(b.peer_id(), FILES).await.unwrap();
        let mut b_ch = timeout(T, b_in.next()).await.unwrap().unwrap();
        if restarting {
            a.say_goodbye(true).await;
        }
        a.shutdown().await;
        // At once, not after the resume timeout.
        let got = timeout(Duration::from_secs(5), b_ch.recv()).await.expect("told at once");
        assert!(matches!(got, Err(Error::Channel(CloseReason::PeerShutdown { restarting: r })) if r == restarting), "{got:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn send_latest_drops_the_oldest_when_the_peer_is_behind() {
    use libp2p_rtc::Frame;
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_in = b.accept(FILES).unwrap();
    a.dial(b.peer_id(), b.listen_addrs().await.unwrap()).await.unwrap();
    let mut a_ch = a.open_channel(b.peer_id(), FILES).await.unwrap();
    let mut b_ch = timeout(T, b_in.next()).await.unwrap().unwrap();

    // B doesn't read while A sends 100: never waits, and what doesn't fit is dropped oldest first.
    for i in 0u32..100 {
        a_ch.send_latest(&i.to_be_bytes()).unwrap();
    }
    a_ch.close().await.unwrap();
    let (mut got, mut lost) = (Vec::new(), 0);
    while let Some(frame) = timeout(T, b_ch.recv_frame()).await.unwrap().unwrap() {
        match frame {
            Frame::Data(m) => got.push(u32::from_be_bytes(m.try_into().unwrap())),
            Frame::Gap(n) => lost += n,
            Frame::Header(_) => unreachable!("channels have no header"),
        }
    }
    assert!(lost > 0, "nothing dropped: {got:?}");
    assert_eq!(got.len() as u64 + lost, 100, "every message arrives or is counted lost");
    assert!(got.windows(2).all(|w| w[0] < w[1]), "in order: {got:?}");
    assert_eq!(got.last(), Some(&99), "the newest always gets through");
}

#[tokio::test(flavor = "multi_thread")]
async fn reset_reaches_the_peer() {
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_in = b.accept(FILES).unwrap();
    a.dial(b.peer_id(), b.listen_addrs().await.unwrap()).await.unwrap();
    let a_ch = a.open_channel(b.peer_id(), FILES).await.unwrap();
    let mut b_ch = timeout(T, b_in.next()).await.unwrap().unwrap();
    a_ch.reset();
    let got = timeout(T, b_ch.recv()).await.unwrap();
    assert!(matches!(got, Err(libp2p_rtc::Error::Channel(libp2p_rtc::CloseReason::Reset))), "{got:?}");
    assert!(b_ch.send(b"x").await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn channels_survive_hole_punching() {
    let mut relay_config = config();
    relay_config.relay = Some(RelayLimits::default());
    relay_config.relay_only_when_reachable = false;
    let (relay, _relay_events) = Node::start(relay_config).await.unwrap();
    let relay_addr = tcp_addr(&relay.listen_addrs().await.unwrap());
    relay.add_external_addr(relay_addr.iter().take(2).collect()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_in = b.accept(FILES).unwrap();
    let circuit = timeout(T, b.reserve(relay_addr)).await.unwrap().unwrap();
    let (a, mut a_events) = Node::start(config()).await.unwrap();
    timeout(T, a.dial(b.peer_id(), vec![circuit])).await.unwrap().unwrap();

    // Opened on the relayed connection, which DCUtR replaces on loopback.
    let mut a_ch = timeout(T, a.open_channel(b.peer_id(), FILES)).await.unwrap().unwrap();
    let mut b_ch = timeout(T, b_in.next()).await.unwrap().unwrap();
    a_ch.send(b"before").await.unwrap();
    assert_eq!(timeout(T, b_ch.recv()).await.unwrap().unwrap().unwrap(), b"before");
    loop {
        match timeout(T, a_events.recv()).await.expect("timed out").unwrap() {
            Event::HolePunched { peer } if peer == b.peer_id() => break,
            Event::HolePunchFailed { error, .. } => panic!("hole punch failed: {error}"),
            _ => {}
        }
    }
    a_ch.send(b"after").await.unwrap();
    assert_eq!(timeout(T, b_ch.recv()).await.unwrap().unwrap().unwrap(), b"after");
    b_ch.send(b"back").await.unwrap();
    assert_eq!(timeout(T, a_ch.recv()).await.unwrap().unwrap().unwrap(), b"back");
    let status = a.status().await.unwrap();
    assert!(status.connections.iter().all(|c| c.kind == libp2p_rtc::ConnectionKind::Direct || c.peer != b.peer_id()));
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_frees_the_ports_while_handles_remain() {
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let addr = tcp_addr(&a.listen_addrs().await.unwrap());
    let keep = a.clone();
    a.shutdown().await;
    assert!(matches!(keep.status().await, Err(libp2p_rtc::Error::Shutdown)));
    let mut again = config();
    again.listen = vec![addr.iter().take(2).collect()];
    Node::start(again).await.expect("port is free again");
}

#[tokio::test(flavor = "multi_thread")]
async fn relays_only_once_a_public_address_is_confirmed() {
    for public in ["/ip4/203.0.113.7/tcp/4001", "/ip6/2a01:4f9::7/tcp/4001"] {
        let mut relay_config = config();
        relay_config.relay = Some(RelayLimits::default()); // relay_only_when_reachable: the default
        let (node, _events) = Node::start(relay_config).await.unwrap();
        assert!(!node.status().await.unwrap().relaying);
        for not_enough in ["/ip4/192.168.1.2/tcp/4001", "/ip6/fd00::2/tcp/4001", "/ip6/201:39a5::2/tcp/4001"] {
            node.add_external_addr(not_enough.parse().unwrap()).await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!node.status().await.unwrap().relaying, "private, unique-local and overlay addresses don't count");
        node.add_external_addr(public.parse().unwrap()).await.unwrap();
        timeout(T, async {
            while !node.status().await.unwrap().relaying {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("relaying once reachable");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn tor_policy_keeps_channels_off_connections_it_refuses() {
    use libp2p_rtc::{Error, TorPolicy};
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_any = b.accept(FILES).unwrap();
    let mut b_tor_only = b.accept_with("/test/tor-only/1", TorPolicy::Only).unwrap();
    let b_addrs = b.listen_addrs().await.unwrap();

    // Tor only, but b has only clearnet addresses: nothing to dial.
    match a.dial_with(b.peer_id(), b_addrs.clone(), TorPolicy::Only).await {
        Err(Error::Dial(_, why)) => assert!(why.contains("no address"), "{why}"),
        other => panic!("dialled without an onion address: {other:?}"),
    }
    a.dial_with(b.peer_id(), b_addrs, TorPolicy::Never).await.unwrap();

    // The clearnet connection doesn't carry a Tor-only channel, whichever side insists.
    match timeout(T, a.open_channel_with(b.peer_id(), FILES, TorPolicy::Only)).await.unwrap() {
        Err(Error::OpenChannel(why)) => assert!(why.contains("tor policy"), "{why}"),
        Ok(_) => panic!("a Tor-only channel opened over clearnet"),
        Err(e) => panic!("{e}"),
    }
    match timeout(T, a.open_channel_with(b.peer_id(), "/test/tor-only/1", TorPolicy::Never)).await.unwrap() {
        Err(Error::OpenChannel(why)) => assert!(why.contains("refused"), "{why}"),
        Ok(_) => panic!("b accepted a channel its Tor-only protocol refuses"),
        Err(e) => panic!("{e}"),
    }
    assert!(timeout(Duration::from_millis(200), b_tor_only.next()).await.is_err(), "nothing reached the app");

    // Never-Tor runs on the clearnet connection as usual.
    let mut a_ch = timeout(T, a.open_channel_with(b.peer_id(), FILES, TorPolicy::Never)).await.unwrap().unwrap();
    let mut b_ch = timeout(T, b_any.next()).await.unwrap().unwrap();
    a_ch.send(b"clearnet").await.unwrap();
    assert_eq!(b_ch.recv().await.unwrap().unwrap(), b"clearnet");
}

/// A TCP forwarder in front of `target`. `freeze()` stops every connection open so far without
/// closing it: neither end hears from the other again, as with a Tor circuit that went quiet.
/// Later connections are forwarded as usual.
async fn freezable_proxy(target: std::net::SocketAddr) -> (Multiaddr, impl Fn()) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

    async fn forward(mut from: impl AsyncRead + Unpin, mut to: impl AsyncWrite + Unpin, frozen: impl Fn() -> bool) {
        let mut buf = vec![0u8; 16 * 1024];
        while !frozen() {
            match timeout(Duration::from_millis(50), from.read(&mut buf)).await {
                Err(_) => continue,
                Ok(Ok(0) | Err(_)) => return,
                Ok(Ok(n)) if to.write_all(&buf[..n]).await.is_err() => return,
                Ok(Ok(_)) => {}
            }
        }
        // Both sockets stay open, and silent, for good.
        std::future::pending::<()>().await;
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: Multiaddr = format!("/ip4/127.0.0.1/tcp/{}", listener.local_addr().unwrap().port()).parse().unwrap();
    let (accepted, frozen_below) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (acc, frozen) = (accepted.clone(), frozen_below.clone());
    tokio::spawn(async move {
        while let Ok((inbound, _)) = listener.accept().await {
            let index = acc.fetch_add(1, Ordering::SeqCst);
            let outbound = tokio::net::TcpStream::connect(target).await.unwrap();
            let ((ir, iw), (or, ow)) = (inbound.into_split(), outbound.into_split());
            let (f1, f2) = (frozen.clone(), frozen.clone());
            tokio::spawn(forward(ir, ow, move || index < f1.load(Ordering::SeqCst)));
            tokio::spawn(forward(or, iw, move || index < f2.load(Ordering::SeqCst)));
        }
    });
    (addr, move || frozen_below.store(accepted.load(Ordering::SeqCst), Ordering::SeqCst))
}

#[tokio::test(flavor = "multi_thread")]
async fn channels_resume_while_the_peer_is_stuck_writing_to_the_old_stream() {
    // The peer that didn't break the connection (we closed it, e.g. moving off Tor) keeps
    // sending into it, unaware, until yamux's window is full. It must still take the resume.
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_in = b.accept(FILES).unwrap();
    let b_tcp = tcp_addr(&b.listen_addrs().await.unwrap()).to_string();
    let port: u16 = b_tcp.split("/tcp/").nth(1).unwrap().split('/').next().unwrap().parse().unwrap();
    let (proxy, freeze) = freezable_proxy(([127, 0, 0, 1], port).into()).await;
    a.dial(b.peer_id(), vec![proxy]).await.unwrap();
    let mut a_ch = a.open_channel(b.peer_id(), FILES).await.unwrap();
    let mut b_ch = timeout(T, b_in.next()).await.unwrap().unwrap();
    b_ch.send(b"before").await.unwrap();
    assert_eq!(timeout(T, a_ch.recv()).await.unwrap().unwrap().unwrap(), b"before");

    freeze();
    // 1 MiB, inside the channel's window but well past yamux's: B's writes hang.
    let chunk = vec![7u8; 64 * 1024];
    for _ in 0..16 {
        b_ch.send(&chunk).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    a.disconnect(b.peer_id()).await.unwrap();

    for i in 0..16 {
        let m = timeout(T, a_ch.recv()).await.unwrap_or_else(|_| panic!("message {i} timed out: the channel didn't resume"));
        assert_eq!(m.unwrap().unwrap(), chunk);
    }
}

/// A node started again in the same process (rtc-node applying new settings) waits for the ports
/// the old one still holds. Found by the chaos lab (plans/chaos-net.md): rtc-node exited instead.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_restarted_on_the_same_ports_waits_for_them() {
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let mut again = config();
    again.listen = a.listen_addrs().await.unwrap().into_iter().map(|a| a.iter().filter(|p| !matches!(p, libp2p::multiaddr::Protocol::P2p(_))).collect()).collect();
    // A stream still held when A shuts down (a channel, a subscription) must not keep its QUIC
    // connection, and so A's socket, alive.
    let (c, _c_events) = Node::start(config()).await.unwrap();
    let mut a_in = a.accept_raw("/test/raw/1").unwrap();
    let quic: Vec<Multiaddr> = a.listen_addrs().await.unwrap().into_iter().filter(|a| a.to_string().contains("/quic-v1")).collect();
    c.dial(a.peer_id(), quic).await.unwrap();
    let _c_stream = timeout(T, c.open_raw(a.peer_id(), "/test/raw/1")).await.unwrap().unwrap();
    let held = timeout(T, a_in.next()).await.unwrap().unwrap();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        a.shutdown().await;
    });
    let (b, _b_events) = timeout(T, Node::start(again)).await.unwrap().expect("listens once A lets go");
    drop(held);
    b.shutdown().await;
}
