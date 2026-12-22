//! Metering end to end on loopback: a relay serves a peer until its free allowance is used up,
//! refuses it, and serves it again once it has paid with proof-of-work.

use std::time::Duration;

use libp2p_rtc::metering::Terms;
use libp2p_rtc::{Config, Event, Keypair, Multiaddr, Node, PeerId, RelayLimits};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::timeout;

const T: Duration = Duration::from_secs(20);
const MIB: u64 = 1024 * 1024;

fn config() -> Config {
    let _ = tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).try_init();
    let mut config = Config::new(Keypair::generate_ed25519());
    // Tor never reaches the network in tests.
    let dir = std::env::temp_dir().join("libp2p-rtc-tests").join(config.keypair.public().to_peer_id().to_string());
    config.onion = libp2p_rtc::OnionConfig { offline: true, ..libp2p_rtc::OnionConfig::in_dir(dir) };
    // No router port mappings, LAN discovery, mesh or relaying unless a test asks for them.
    (config.upnp, config.mdns, config.mesh_peers, config.relay) = (false, false, 0, None);
    config.dns = false;
    config.hole_punching = false; // on loopback DCUtR always wins, and we want to stay relayed
    config.listen = vec!["/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap()];
    config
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

async fn disconnected(events: &mut UnboundedReceiver<Event>, peer: PeerId) {
    loop {
        match timeout(T, events.recv()).await.expect("timed out").expect("node gone") {
            Event::Disconnected { peer: p } if p == peer => return,
            _ => {}
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn relay_meters_peers_and_accepts_proof_of_work() {
    let mut relay_config = config();
    relay_config.relay = Some(RelayLimits {
        // 2 MiB free (a circuit is cut at 4 MiB owed); PoW at 4 KiB per expected hash, so a few
        // MiB of credit takes ~1000 hashes.
        terms: Terms { free_allowance: 2 * MIB, pow_bytes_per_hash: 4096, ..Terms::default() },
        ..RelayLimits::default()
    });
    relay_config.relay_only_when_reachable = false;
    let (relay, _relay_events) = Node::start(relay_config).await.unwrap();
    let relay_addr: Multiaddr = relay.listen_addrs().await.unwrap().remove(0);
    relay.add_external_addr(relay_addr.iter().take(3).collect()).await.unwrap();

    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_in = b.accept("/test/bulk/1").unwrap();
    let circuit = timeout(T, b.reserve(relay_addr)).await.expect("timed out").unwrap();
    let (a, mut a_events) = Node::start(config()).await.unwrap();

    // 3 MiB through the relay: past the allowance, short of the cut.
    timeout(T, a.dial(b.peer_id(), vec![circuit.clone()])).await.expect("timed out").unwrap();
    let mut a_ch = a.open_channel(b.peer_id(), "/test/bulk/1").await.unwrap();
    let mut b_ch = timeout(T, b_in.next()).await.unwrap().unwrap();
    let receiving = tokio::spawn(async move {
        let mut got = 0;
        while got < 3 * MIB {
            got += b_ch.recv().await.unwrap().unwrap().len() as u64;
        }
    });
    for _ in 0..48 {
        a_ch.send(&[7u8; 64 * 1024]).await.unwrap();
    }
    timeout(T, receiving).await.expect("timed out").unwrap();

    // The relay counts what A sent: A owes ~3 MiB; A records that the relay carried 3 MiB for it.
    wait_for("the relay to charge A", || relay.balance(&a.peer_id()) <= -3 * i128::from(MIB)).await;
    wait_for("A to count the same", || a.balance(&relay.peer_id()) >= 3 * i128::from(MIB)).await;

    // Past the allowance: a new circuit is refused.
    a.disconnect(b.peer_id()).await.unwrap();
    disconnected(&mut a_events, b.peer_id()).await;
    let refused = timeout(T, a.dial(b.peer_id(), vec![circuit.clone()])).await.expect("timed out");
    assert!(refused.is_err(), "relay should refuse a peer in debt");

    // Repay with proof-of-work, and the relay serves again.
    let credited = timeout(T, a.buy_credit(relay.peer_id(), 4 * MIB)).await.expect("timed out").unwrap();
    assert!(credited >= 4 * MIB, "credited {credited}");
    assert!(relay.balance(&a.peer_id()) > -2 * i128::from(MIB));
    timeout(T, a.dial(b.peer_id(), vec![circuit])).await.expect("timed out").unwrap();
}

/// A payment that takes long (here ~2^30 hashes) stops once the payer shuts down: solving
/// doesn't outlive the node, nor hold up its exit.
#[tokio::test(flavor = "multi_thread")]
async fn a_payment_stops_when_the_payer_shuts_down() {
    let mut relay_config = config();
    relay_config.relay = Some(RelayLimits { terms: Terms { pow_bytes_per_hash: 1, ..Terms::default() }, ..RelayLimits::default() });
    relay_config.relay_only_when_reachable = false;
    let (relay, _relay_events) = Node::start(relay_config).await.unwrap();
    let relay_addr: Multiaddr = relay.listen_addrs().await.unwrap().remove(0);
    let (payer, _payer_events) = Node::start(config()).await.unwrap();
    timeout(T, payer.dial(relay.peer_id(), vec![relay_addr])).await.unwrap().unwrap();
    let paying = {
        let payer = payer.clone();
        let relay = relay.peer_id();
        tokio::spawn(async move { payer.buy_credit(relay, 1 << 30).await })
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!paying.is_finished(), "still solving");
    payer.shutdown().await;
    let result = timeout(Duration::from_secs(10), paying).await.expect("the payment went on after shutdown").unwrap();
    assert!(result.is_err(), "{result:?}");
}

/// The relay counts what a circuit carries as it goes, so a sender doesn't get past its credit on a
/// circuit it opened while it had some: a whole allowance past it, the circuit is cut.
#[tokio::test(flavor = "multi_thread")]
async fn relay_cuts_a_circuit_whose_sender_runs_out_of_credit() {
    let mut relay_config = config();
    relay_config.relay = Some(RelayLimits { terms: Terms { free_allowance: MIB, ..Terms::default() }, ..RelayLimits::default() });
    relay_config.relay_only_when_reachable = false;
    let (relay, _relay_events) = Node::start(relay_config).await.unwrap();
    let relay_addr: Multiaddr = relay.listen_addrs().await.unwrap().remove(0);
    relay.add_external_addr(relay_addr.iter().take(3).collect()).await.unwrap();

    let (b, _b_events) = Node::start(config()).await.unwrap();
    let mut b_in = b.accept("/test/bulk/1").unwrap();
    let circuit = timeout(T, b.reserve(relay_addr)).await.expect("timed out").unwrap();
    let (a, _a_events) = Node::start(config()).await.unwrap();
    timeout(T, a.dial(b.peer_id(), vec![circuit])).await.expect("timed out").unwrap();
    let mut a_ch = a.open_channel(b.peer_id(), "/test/bulk/1").await.unwrap();
    let mut a_state = a_ch.state();
    let mut b_ch = timeout(T, b_in.next()).await.unwrap().unwrap();
    let received = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let counted = received.clone();
    tokio::spawn(async move {
        while let Ok(Some(m)) = b_ch.recv().await {
            counted.fetch_add(m.len() as u64, std::sync::atomic::Ordering::Relaxed);
        }
    });
    tokio::spawn(async move {
        for _ in 0..128 {
            if a_ch.send(&[7u8; 64 * 1024]).await.is_err() {
                return;
            }
        }
    });
    timeout(T, a_state.wait_for(|s| *s != libp2p_rtc::ChannelState::Open)).await.expect("the circuit was never cut").unwrap();
    let got = received.load(std::sync::atomic::Ordering::Relaxed);
    assert!(got < 4 * MIB, "B got {got} bytes: well past the cut at 2 MiB owed");
    assert!(relay.balance(&a.peer_id()) <= -2 * i128::from(MIB) + 64 * 1024);
}
