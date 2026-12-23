//! Finding peers by id alone: through the DHT, and through hints apps hand around.

use std::time::Duration;

use libp2p_rtc::{Config, Error, Keypair, Multiaddr, Node, RelayLimits};
use tokio::time::timeout;

const T: Duration = Duration::from_secs(20);

fn config() -> Config {
    let _ = tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).try_init();
    let mut config = Config::new(Keypair::generate_ed25519());
    // Tor never reaches the network in tests.
    let dir = std::env::temp_dir().join("libp2p-rtc-tests").join(config.keypair.public().to_peer_id().to_string());
    config.onion = libp2p_rtc::OnionConfig { offline: true, ..libp2p_rtc::OnionConfig::in_dir(dir) };
    // No router port mappings, LAN discovery, mesh or relaying unless a test asks for them.
    (config.upnp, config.mdns, config.mesh_peers, config.relay) = (false, false, 0, None);
    config.dns = false;
    config.hole_punching = false;
    config.listen = vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()];
    config
}

async fn connected(node: &Node, peer: libp2p_rtc::PeerId) -> bool {
    node.status().await.unwrap().connections.iter().any(|c| c.peer == peer)
}

#[tokio::test(flavor = "multi_thread")]
async fn peers_are_found_by_id_through_the_dht() {
    found_by_id("/ip4/127.0.0.1/tcp/0").await;
}

/// The same over QUIC, where a dropped stream must not lose the DHT's answers (PATCHED.md in
/// vendor/libp2p-quic).
#[tokio::test(flavor = "multi_thread")]
async fn peers_are_found_by_id_through_the_dht_over_quic() {
    found_by_id("/ip4/127.0.0.1/udp/0/quic-v1").await;
}

async fn found_by_id(listen: &str) {
    let config = || {
        let mut c = config();
        c.listen = vec![listen.parse().unwrap()];
        c
    };
    // A public node (DHT server once its external address is confirmed).
    let mut server_config = config();
    server_config.relay = Some(RelayLimits::default());
    server_config.relay_only_when_reachable = false;
    let (server, _server_events) = Node::start(server_config).await.unwrap();
    let server_addr: Multiaddr = server.listen_addrs().await.unwrap().remove(0);
    // Its address without the trailing /p2p: ip and port, plus quic-v1 for QUIC.
    let parts = server_addr.iter().take_while(|p| !p.to_string().starts_with("/p2p/")).count();
    server.add_external_addr(server_addr.iter().take(parts).collect()).await.unwrap();

    // B publishes its record through the server. Gossipsub doesn't keep messages, so A, joining
    // later, can only learn B's addresses from the DHT.
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let _b_in = b.accept("/test/found/1").unwrap();
    b.dial(server.peer_id(), vec![server_addr.clone()]).await.unwrap();
    timeout(T, async {
        while server.resolve(b.peer_id()).await.unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("B's record never reached the server");
    tokio::time::sleep(Duration::from_millis(500)).await; // the DHT put follows identify

    let (a, _a_events) = Node::start(config()).await.unwrap();
    a.dial(server.peer_id(), vec![server_addr]).await.unwrap();
    timeout(T, async {
        loop {
            match a.connect(b.peer_id(), None).await {
                Ok(()) => break,
                Err(e) => {
                    tracing::debug!(error = %e, "not found yet");
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        }
    })
    .await
    .expect("A never found B");
    assert!(connected(&a, b.peer_id()).await);
    a.open_channel(b.peer_id(), "/test/found/1").await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn hints_connect_peers_that_know_nothing_else() {
    let (a, _a_events) = Node::start(config()).await.unwrap();
    let (b, _b_events) = Node::start(config()).await.unwrap();
    let (c, _c_events) = Node::start(config()).await.unwrap();
    assert!(matches!(a.connect(b.peer_id(), None).await, Err(Error::NotFound(_))));

    let b_hint = b.hint().await.unwrap();
    assert!(b_hint.starts_with("rtc1."));
    let wrong = a.connect(c.peer_id(), Some(&b_hint)).await;
    assert!(matches!(wrong, Err(Error::BadHint(_))), "{wrong:?}");
    assert!(matches!(a.connect(b.peer_id(), Some("garbage")).await, Err(Error::BadHint(_))));

    timeout(T, a.connect(b.peer_id(), Some(&b_hint))).await.unwrap().unwrap();
    assert!(connected(&a, b.peer_id()).await);
    // Connected already: no hint needed.
    a.connect(b.peer_id(), None).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn nodes_mesh_with_peers_they_hear_of_and_remember_them() {
    let mut relay_config = config();
    relay_config.relay = Some(RelayLimits::default());
    relay_config.relay_only_when_reachable = false;
    let (relay, _relay_events) = Node::start(relay_config).await.unwrap();
    let relay_addr: Multiaddr = relay.listen_addrs().await.unwrap().remove(0);
    relay.add_external_addr(relay_addr.iter().take(2).collect()).await.unwrap();

    // A is reachable through the relay; B only knows the relay. Neither app asks for the other.
    let mut a_config = config();
    a_config.mesh_peers = 6;
    let (a, _a_events) = Node::start(a_config).await.unwrap();
    timeout(T, a.reserve(relay_addr.clone())).await.unwrap().unwrap();
    let mut b_config = config();
    b_config.mesh_peers = 6;
    let (b, _b_events) = Node::start(b_config).await.unwrap();
    b.dial(relay.peer_id(), vec![relay_addr]).await.unwrap();

    timeout(T, async {
        while !connected(&b, a.peer_id()).await {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("B never meshed with A");
    // Both remember each other (and the relay) for next time.
    timeout(T, async {
        while !b.peer_book().peers.contains_key(&a.peer_id()) || !a.peer_book().peers.contains_key(&b.peer_id()) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("peer books");
    assert!(b.peer_book().peers.contains_key(&relay.peer_id()));
}

/// The web of trust: A and D trust B, so B shows them its edges (it shows them only to peers that
/// prove they trust it), and they weigh whom B trusts. C trusts nobody: it can't ask.
#[tokio::test(flavor = "multi_thread")]
async fn trust_edges_reach_peers_that_are_trusted_back() {
    let start = || async { Node::start(config()).await.unwrap() };
    let ((a, _ea), (b, _eb), (c, _ec), (d, _ed)) = (start().await, start().await, start().await, start().await);
    let b_addrs = b.listen_addrs().await.unwrap();
    for n in [&a, &d] {
        n.dial(b.peer_id(), b_addrs.clone()).await.unwrap();
    }
    b.set_trust(a.peer_id(), Some(100));
    b.set_trust(c.peer_id(), Some(50));
    a.set_trust(b.peer_id(), Some(80));
    d.set_trust(b.peer_id(), Some(100));
    timeout(T, async {
        while !a.trust().weights.contains_key(&c.peer_id()) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("A never learned whom B trusts");
    let graph = a.trust();
    assert!((graph.weights[&b.peer_id()] - 0.8).abs() < 1e-9);
    assert!((graph.weights[&c.peer_id()] - 0.8 * 0.5 * 0.5).abs() < 1e-9);
    assert!(graph.edges.iter().any(|e| e.truster == b.peer_id() && e.trusted == c.peer_id() && e.weight == 50));
    // D trusts B fully: whom B trusts counts for D at half B's weight.
    timeout(T, async {
        while !d.trust().weights.contains_key(&c.peer_id()) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("D never learned whom B trusts");
    let d_weights = d.trust().weights;
    assert!((d_weights[&a.peer_id()] - 0.5).abs() < 1e-9 && (d_weights[&c.peer_id()] - 0.25).abs() < 1e-9, "{d_weights:?}");
    assert!(c.trust().weights.is_empty(), "C trusts nobody");
}
