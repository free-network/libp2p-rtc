//! Topic relaying on loopback: two peers behind one relay hear each other on an app topic the
//! relay doesn't use; the relay charges the publisher, drops it once out of credit, and carries
//! it again after it has paid.

use std::time::Duration;

use libp2p_rtc::metering::Terms;
use libp2p_rtc::{Config, Keypair, Multiaddr, Node, RelayLimits};
use tokio::time::timeout;

const T: Duration = Duration::from_secs(30);
const KIB: u64 = 1024;
const TOPIC: &str = "/test/search/1";

fn config() -> Config {
    let _ = tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).try_init();
    let mut config = Config::new(Keypair::generate_ed25519());
    let dir = std::env::temp_dir().join("libp2p-rtc-tests").join(config.keypair.public().to_peer_id().to_string());
    config.onion = libp2p_rtc::OnionConfig { offline: true, ..libp2p_rtc::OnionConfig::in_dir(dir) };
    (config.upnp, config.mdns, config.mesh_peers, config.relay) = (false, false, 0, None);
    config.dns = false;
    config.hole_punching = false;
    config.listen = vec!["/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap()];
    config
}

/// Publishes `message` (made unique) until `sub` hears that very message, or gives up after
/// `within`. Unique, so messages still in flight from before don't count.
async fn heard(a: &Node, sub: &mut libp2p_rtc::TopicSubscription, message: &[u8], within: Duration) -> bool {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    timeout(within, async {
        loop {
            let mut unique = message.to_vec();
            unique.extend_from_slice(&N.fetch_add(1, std::sync::atomic::Ordering::Relaxed).to_be_bytes());
            a.topic_publish(TOPIC, unique.clone()).await.unwrap();
            let wait = tokio::time::Instant::now() + Duration::from_millis(300);
            while let Ok(Some(m)) = tokio::time::timeout_at(wait, sub.next()).await {
                if m.data == unique {
                    return;
                }
            }
        }
    })
    .await
    .is_ok()
}

#[tokio::test(flavor = "multi_thread")]
async fn relays_carry_topics_for_peers_and_charge_the_publisher() {
    let mut relay_config = config();
    relay_config.relay = Some(RelayLimits {
        // 64 KiB free; messages are dropped from 128 KiB owed. PoW at 4 KiB per hash.
        terms: Terms { free_allowance: 64 * KIB, pow_bytes_per_hash: 4096, ..Terms::default() },
        ..RelayLimits::default()
    });
    relay_config.relay_only_when_reachable = false;
    let (relay, _re) = Node::start(relay_config).await.unwrap();
    let relay_addr: Multiaddr = relay.listen_addrs().await.unwrap().remove(0);
    relay.add_external_addr(relay_addr.iter().take(3).collect()).await.unwrap();

    // A and B only know the relay. Subscribing first means the reservation tells it the topic.
    let (a, _ae) = Node::start(config()).await.unwrap();
    let (b, _be) = Node::start(config()).await.unwrap();
    let _a_sub = a.topic_subscribe(TOPIC).await.unwrap();
    let mut b_sub = b.topic_subscribe(TOPIC).await.unwrap();
    timeout(T, a.reserve(relay_addr.clone())).await.unwrap().unwrap();
    timeout(T, b.reserve(relay_addr)).await.unwrap().unwrap();

    let message = vec![1u8; 2 * KIB as usize];
    assert!(heard(&a, &mut b_sub, &message, T).await, "B never heard A through the relay");
    assert!(relay.balance(&a.peer_id()) < 0, "the publisher pays for what the relay carried");
    assert_eq!(relay.balance(&b.peer_id()), 0, "listening is free");

    // Past two allowances owed, the relay drops A's messages.
    while relay.balance(&a.peer_id()) > -128 * KIB as i128 {
        a.topic_publish(TOPIC, message.clone()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(!heard(&a, &mut b_sub, &message, Duration::from_secs(3)).await, "out of credit, A is dropped");

    // A changing its topics tells the relay again; the relay asks it to pay, and it does.
    let _a_other = a.topic_subscribe("/test/other/1").await.unwrap();
    timeout(T, async {
        while relay.balance(&a.peer_id()) <= -64 * (KIB as i128) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("A never paid");
    assert!(heard(&a, &mut b_sub, &message, T).await, "carried again after paying");
}

async fn public_relay() -> (Node, Multiaddr) {
    let mut c = config();
    // The DHT over TCP: over QUIC its requests are lost on loopback (the vendored libp2p-quic
    // resets dropped streams, and kad drops a stream right after flushing a request).
    c.listen = vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()];
    c.relay = Some(RelayLimits::default());
    c.relay_only_when_reachable = false;
    let (node, events) = Node::start(c).await.unwrap();
    std::mem::forget(events);
    let addr: Multiaddr = node.listen_addrs().await.unwrap().remove(0);
    node.add_external_addr(addr.iter().take(2).collect()).await.unwrap();
    (node, addr)
}

#[tokio::test(flavor = "multi_thread")]
async fn relays_carrying_a_topic_find_each_other_in_the_dht() {
    // S: a DHT server both relays know. R1 and R2 don't know each other.
    let (s, s_addr) = public_relay().await;
    let (r1, r1_addr) = public_relay().await;
    let (r2, r2_addr) = public_relay().await;
    r1.dial(s.peer_id(), vec![s_addr.clone()]).await.unwrap();
    r2.dial(s.peer_id(), vec![s_addr]).await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await; // identify puts them in each other's routing tables

    let (a, _ae) = Node::start(config()).await.unwrap();
    let (b, _be) = Node::start(config()).await.unwrap();
    let _a_sub = a.topic_subscribe(TOPIC).await.unwrap();
    let mut b_sub = b.topic_subscribe(TOPIC).await.unwrap();
    timeout(T, a.reserve(r1_addr)).await.unwrap().unwrap();
    timeout(T, b.reserve(r2_addr)).await.unwrap().unwrap();

    // Whichever relay looked first may find the other only on its next look (every 30 s).
    assert!(heard(&a, &mut b_sub, b"query", Duration::from_secs(70)).await, "B never heard A across two relays");
    assert!(r1.status().await.unwrap().connections.iter().any(|c| c.peer == r2.peer_id()), "the relays connected");
}
