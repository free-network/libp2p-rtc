//! App topics: publish/subscribe over the gossipsub mesh.

use std::time::Duration;

use libp2p_rtc::{Config, Error, Keypair, Multiaddr, Node};
use tokio::time::timeout;

const T: Duration = Duration::from_secs(20);

fn config() -> Config {
    let _ = tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).try_init();
    let mut config = Config::new(Keypair::generate_ed25519());
    let dir = std::env::temp_dir().join("libp2p-rtc-tests").join(config.keypair.public().to_peer_id().to_string());
    config.onion = libp2p_rtc::OnionConfig { offline: true, ..libp2p_rtc::OnionConfig::in_dir(dir) };
    (config.upnp, config.mdns, config.mesh_peers, config.relay) = (false, false, 0, None);
    config.dns = false;
    config.hole_punching = false;
    config.listen = vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()];
    config
}

async fn addr(node: &Node) -> Multiaddr {
    node.listen_addrs().await.unwrap().remove(0)
}

#[tokio::test(flavor = "multi_thread")]
async fn messages_cross_the_mesh_on_their_own_topic() {
    // A — B — C: A and C aren't connected, so C hears A only if B forwards.
    let (a, _ae) = Node::start(config()).await.unwrap();
    let (b, _be) = Node::start(config()).await.unwrap();
    let (c, _ce) = Node::start(config()).await.unwrap();
    let mut b_sub = b.topic_subscribe("/test/search/1").await.unwrap();
    let mut c_sub = c.topic_subscribe("/test/search/1").await.unwrap();
    let _a_sub = a.topic_subscribe("/test/search/1").await.unwrap();
    a.dial(b.peer_id(), vec![addr(&b).await]).await.unwrap();
    c.dial(b.peer_id(), vec![addr(&b).await]).await.unwrap();

    // The mesh forms on gossipsub's heartbeat: publish until C hears one.
    let heard = timeout(T, async {
        let mut n = 0u32;
        loop {
            n += 1;
            a.topic_publish("/test/search/1", format!("query {n}").into_bytes()).await.unwrap();
            if let Ok(Some(m)) = timeout(Duration::from_millis(500), c_sub.next()).await {
                break m;
            }
        }
    })
    .await
    .expect("C never heard A");
    assert_eq!(heard.topic, "/test/search/1");
    assert_eq!(heard.source, Some(a.peer_id()));
    assert!(String::from_utf8(heard.data).unwrap().starts_with("query "));
    assert!(timeout(T, b_sub.next()).await.unwrap().is_some(), "B hears it too");

    // Other topics stay apart.
    let mut other = c.topic_subscribe("/test/other/1").await.unwrap();
    a.topic_publish("/test/search/1", b"again".to_vec()).await.unwrap();
    assert!(timeout(Duration::from_secs(2), other.next()).await.is_err());

    // Bad names and oversized messages fail up front.
    assert!(matches!(a.topic_subscribe("no-slash").await, Err(Error::BadTopic(_))));
    let big = vec![0; libp2p_rtc::MAX_TOPIC_MESSAGE + 1];
    assert!(matches!(a.topic_publish("/test/search/1", big).await, Err(Error::Publish(_))));
}
