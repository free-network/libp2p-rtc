//! Onion relaying on loopback: the relay "dials the onion address" over plain TCP to the target
//! (`OnionConfig::pipe_to`, so no Tor network is needed), and the client pays for both directions.
//! The real Tor path is covered by the NixOS VM test (private Tor network).

use std::time::Duration;

use libp2p_rtc::metering::Terms;
use libp2p::multiaddr::Protocol;
use libp2p_rtc::{Config, ConnectionKind, Keypair, Multiaddr, Node, OnionRelayLimits, PeerId, RelayLimits};
use tokio::time::timeout;

const T: Duration = Duration::from_secs(20);
const MIB: u64 = 1024 * 1024;
const ONION: &str = "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd";

fn config() -> Config {
    let _ = tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).try_init();
    let mut config = Config::new(Keypair::generate_ed25519());
    let dir = std::env::temp_dir().join("libp2p-rtc-tests").join(config.keypair.public().to_peer_id().to_string());
    config.onion = libp2p_rtc::OnionConfig { offline: true, ..libp2p_rtc::OnionConfig::in_dir(dir) };
    (config.upnp, config.mdns, config.mesh_peers, config.relay) = (false, false, 0, None);
    (config.dns, config.hole_punching) = (false, false);
    config.listen = vec!["/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap()];
    config
}

/// A relay serving onion pipes, piping to `pipe_to` instead of Tor (Tor's offline without it).
async fn relay(free_allowance: u64, onion: Option<OnionRelayLimits>, pipe_to: Option<std::net::SocketAddr>) -> (Node, Multiaddr) {
    let mut config = config();
    config.relay = Some(RelayLimits { onion, terms: Terms { free_allowance, ..Terms::default() }, ..RelayLimits::default() });
    config.relay_only_when_reachable = false;
    config.onion.pipe_to = pipe_to;
    let (relay, _events) = Node::start(config).await.unwrap();
    let addr = relay.listen_addrs().await.unwrap().remove(0);
    (relay, addr)
}

/// A target listening on TCP (where the relay pipes to), and its address.
async fn target() -> (Node, std::net::SocketAddr) {
    let mut config = config();
    config.listen = vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()];
    let (node, _events) = Node::start(config).await.unwrap();
    let addr = node.listen_addrs().await.unwrap().remove(0);
    let port = addr.iter().find_map(|p| if let Protocol::Tcp(port) = p { Some(port) } else { None }).unwrap();
    (node, ([127, 0, 0, 1], port).into())
}

fn piped(relay_addr: &Multiaddr, peer: PeerId) -> Multiaddr {
    let hash: [u8; 35] = data_encoding::BASE32_NOPAD.decode(ONION.to_ascii_uppercase().as_bytes()).unwrap().try_into().unwrap();
    let onion = Protocol::Onion3((hash, 4001).into());
    relay_addr.clone().with(Protocol::P2pCircuit).with(onion).with(Protocol::P2p(peer))
}

async fn wait_for(what: &str, mut condition: impl FnMut() -> bool) {
    timeout(T, async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

#[tokio::test(flavor = "multi_thread")]
async fn pipe_carries_channels_and_is_billed_both_ways() {
    let (b, b_tcp) = target().await;
    let (relay, relay_addr) = relay(64 * MIB, Some(OnionRelayLimits::default()), Some(b_tcp)).await;
    let mut b_in = b.accept("/test/bulk/1").unwrap();
    let (a, _a_events) = Node::start(config()).await.unwrap();

    timeout(T, a.dial(b.peer_id(), vec![piped(&relay_addr, b.peer_id())])).await.expect("timed out").unwrap();
    let status = a.status().await.unwrap();
    let kinds: Vec<_> = status.connections.iter().filter(|c| c.peer == b.peer_id()).map(|c| c.kind.clone()).collect();
    assert_eq!(kinds, vec![ConnectionKind::Relayed { relay: relay.peer_id() }]);

    // 2 MiB each way. A reads the echoes while it sends: sending all first deadlocks once both
    // windows fill (B blocks echoing to A, so stops reading, so A blocks sending).
    let a_ch = timeout(T, a.open_channel(b.peer_id(), "/test/bulk/1")).await.expect("timed out").unwrap();
    let (mut a_read, mut a_write) = a_ch.split();
    let mut b_ch = timeout(T, b_in.next()).await.unwrap().unwrap();
    let echo = tokio::spawn(async move {
        let mut got = 0;
        while got < 2 * MIB {
            let msg = b_ch.recv().await.unwrap().unwrap();
            got += msg.len() as u64;
            b_ch.send(&msg).await.unwrap();
        }
        b_ch
    });
    let sending = tokio::spawn(async move {
        for _ in 0..32 {
            a_write.send(&[7u8; 64 * 1024]).await.unwrap();
        }
        a_write
    });
    let mut got = 0;
    while got < 2 * MIB {
        got += timeout(T, a_read.recv()).await.expect("timed out").unwrap().unwrap().len() as u64;
    }
    let _a_write = timeout(T, sending).await.expect("timed out").unwrap();
    let _b_ch = timeout(T, echo).await.expect("timed out").unwrap();

    // What came back is counted the same on both sides; what A sent arrives as receipts.
    let back = || relay.ledger().accounts.get(&a.peer_id()).map_or(0, |acc| acc.piped_for_them);
    wait_for("both sides to count the same bytes coming back", || {
        back() >= 2 * MIB && a.ledger().accounts.get(&relay.peer_id()).map_or(0, |acc| acc.piped_for_us) == back()
    })
    .await;
    wait_for("the relay to charge both ways", || relay.balance(&a.peer_id()) <= -4 * i128::from(MIB)).await;
    wait_for("A to owe the same", || a.balance(&relay.peer_id()) >= 4 * i128::from(MIB)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn relay_refuses_without_credit_service_or_route() {
    let (b, b_tcp) = target().await;
    let (a, _a_events) = Node::start(config()).await.unwrap();

    // No credit: an allowance of 0.
    let (_broke, relay_addr) = relay(0, Some(OnionRelayLimits::default()), Some(b_tcp)).await;
    let refused = timeout(T, a.dial(b.peer_id(), vec![piped(&relay_addr, b.peer_id())])).await.expect("timed out");
    assert!(refused.unwrap_err().to_string().contains("NoCredit"));

    // Not served.
    let (_plain, relay_addr) = relay(64 * MIB, None, Some(b_tcp)).await;
    let refused = timeout(T, a.dial(b.peer_id(), vec![piped(&relay_addr, b.peer_id())])).await.expect("timed out");
    assert!(refused.is_err());

    // Served, but Tor is offline: the onion address is unreachable.
    let (_offline, relay_addr) = relay(64 * MIB, Some(OnionRelayLimits::default()), None).await;
    let refused = timeout(T, a.dial(b.peer_id(), vec![piped(&relay_addr, b.peer_id())])).await.expect("timed out");
    assert!(refused.unwrap_err().to_string().contains("Unreachable"));
}
