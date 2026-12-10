//! Finding peers by id alone: through the DHT, and through hints apps hand around.

use std::time::Duration;

use libp2p_rtc::{Config, Error, Keypair, Multiaddr, Node, RelayLimits};
use tokio::time::timeout;

const T: Duration = Duration::from_secs(20);

fn config() -> Config {
    let _ = tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).try_init();
    let mut config = Config::new(Keypair::generate_ed25519());
    // No router port mappings, LAN discovery or relaying unless a test asks for them.
    (config.upnp, config.mdns, config.relay) = (false, false, None);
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
    // A public node (DHT server once its external address is confirmed).
    let mut server_config = config();
    server_config.relay = Some(RelayLimits::default());
    server_config.relay_only_when_reachable = false;
    let (server, _server_events) = Node::start(server_config).await.unwrap();
    let server_addr: Multiaddr = server.listen_addrs().await.unwrap().remove(0);
    server.add_external_addr(server_addr.iter().take(2).collect()).await.unwrap();

    // B publishes its record through the server. Floodsub doesn't keep messages, so A, joining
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
