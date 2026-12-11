//! Tor transport and onion-only mode. The live test needs the Tor network:
//! `cargo test --test tor -- --ignored --nocapture` (takes a few minutes).

use std::path::PathBuf;
use std::time::Duration;

use libp2p_rtc::{Config, Error, Keypair, Node, OnionConfig};
use tokio::time::timeout;

fn onion_config(name: &str) -> OnionConfig {
    let dir: PathBuf = std::env::temp_dir().join(format!("libp2p-rtc-test-{}-{name}", std::process::id()));
    OnionConfig { nickname: name.into(), ..OnionConfig::in_dir(dir) }
}

#[tokio::test]
async fn onion_only_refuses_settings_that_leak_the_ip() {
    let mut config = Config::onion_only(Keypair::generate_ed25519(), onion_config("leak"));
    config.dns = true;
    match Node::start(config).await {
        Err(Error::Setup(why)) => assert!(why.contains("DNS"), "{why}"),
        Err(e) => panic!("wrong error: {e}"),
        Ok(_) => panic!("onion-only mode started with DNS enabled"),
    }
    let mut config = Config::onion_only(Keypair::generate_ed25519(), onion_config("leak2"));
    config.listen = vec!["/ip4/0.0.0.0/tcp/0".parse().unwrap()];
    assert!(matches!(Node::start(config).await, Err(Error::Setup(_))));
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the Tor network"]
async fn onion_only_peers_exchange_messages() {
    let _ = tracing_subscriber::fmt().with_env_filter("libp2p_rtc=info").try_init();
    let minutes = |m: u64| Duration::from_secs(60 * m);
    let (a, _a_events) = Node::start(Config::onion_only(Keypair::generate_ed25519(), onion_config("a"))).await.unwrap();
    let (b, _b_events) = Node::start(Config::onion_only(Keypair::generate_ed25519(), onion_config("b"))).await.unwrap();
    let mut b_in = b.accept("/test/tor/1").unwrap();
    let b_addrs = b.listen_addrs().await.unwrap();
    assert!(b_addrs.iter().all(|a| a.to_string().starts_with("/onion3/")), "only onion addresses: {b_addrs:?}");

    // The descriptor takes a while to publish; retry until the onion service is reachable.
    let dialled = timeout(minutes(5), async {
        loop {
            match a.dial(b.peer_id(), b_addrs.clone()).await {
                Ok(()) => break,
                Err(e) => {
                    println!("dial failed, retrying: {e}");
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
            }
        }
    });
    dialled.await.expect("onion service never became reachable");

    let mut a_ch = timeout(minutes(1), a.open_channel(b.peer_id(), "/test/tor/1")).await.unwrap().unwrap();
    let mut b_ch = timeout(minutes(1), b_in.next()).await.unwrap().unwrap();
    a_ch.send(b"over tor").await.unwrap();
    assert_eq!(timeout(minutes(1), b_ch.recv()).await.unwrap().unwrap().unwrap(), b"over tor");
    b_ch.send(b"ack").await.unwrap();
    assert_eq!(timeout(minutes(1), a_ch.recv()).await.unwrap().unwrap().unwrap(), b"ack");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the Tor network"]
async fn tor_only_channels_take_the_onion_path_next_to_clearnet() {
    use libp2p_rtc::{ConnectionKind, TorPolicy};
    let _ = tracing_subscriber::fmt().with_env_filter("libp2p_rtc=info").try_init();
    let minutes = |m: u64| Duration::from_secs(60 * m);
    let node = |name: &str| {
        let mut config = Config::new(Keypair::generate_ed25519());
        config.onion = onion_config(name);
        (config.upnp, config.mdns, config.mesh_peers, config.relay) = (false, false, 0, None);
        config.listen = vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()];
        config
    };
    let (a, _a_events) = Node::start(node("ca")).await.unwrap();
    let (b, _b_events) = Node::start(node("cb")).await.unwrap();
    let mut b_in = b.accept_with("/test/tor/1", TorPolicy::Only).unwrap();
    let b_addrs = b.listen_addrs().await.unwrap();
    a.dial_with(b.peer_id(), b_addrs.clone(), TorPolicy::Never).await.unwrap();

    // Next to the clearnet connection, a Tor one, once b's onion service is published.
    timeout(minutes(5), async {
        while let Err(e) = a.dial_with(b.peer_id(), b_addrs.clone(), TorPolicy::Only).await {
            println!("onion dial failed, retrying: {e}");
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    })
    .await
    .expect("onion service never became reachable");
    let kinds: Vec<ConnectionKind> = a.status().await.unwrap().connections.iter().filter(|c| c.peer == b.peer_id()).map(|c| c.kind.clone()).collect();
    assert!(kinds.contains(&ConnectionKind::Tor) && kinds.contains(&ConnectionKind::Direct), "{kinds:?}");

    let mut a_ch = timeout(minutes(1), a.open_channel_with(b.peer_id(), "/test/tor/1", TorPolicy::Only)).await.unwrap().unwrap();
    let mut b_ch = timeout(minutes(1), b_in.next()).await.unwrap().unwrap();
    a_ch.send(b"over tor").await.unwrap();
    assert_eq!(timeout(minutes(1), b_ch.recv()).await.unwrap().unwrap().unwrap(), b"over tor");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs the Tor network"]
async fn peers_reached_over_tor_move_to_clearnet() {
    use libp2p_rtc::{ConnectionKind, TorPolicy};
    let _ = tracing_subscriber::fmt().with_env_filter("libp2p_rtc=info").try_init();
    let minutes = |m: u64| Duration::from_secs(60 * m);
    let node = |name: &str| {
        let mut config = Config::new(Keypair::generate_ed25519());
        config.onion = onion_config(name);
        (config.upnp, config.mdns, config.mesh_peers, config.relay) = (false, false, 0, None);
        config.listen = vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()];
        config.tor_upgrade_every = Some(Duration::from_secs(2));
        config
    };
    let (a, _a_events) = Node::start(node("ua")).await.unwrap();
    let (b, _b_events) = Node::start(node("ub")).await.unwrap();
    let mut b_in = b.accept("/test/tor/2").unwrap();
    let onion: Vec<_> = b.listen_addrs().await.unwrap().into_iter().filter(|a| a.to_string().starts_with("/onion3/")).collect();

    // Reach B over Tor only (as when its clearnet addresses were stale), with a channel open.
    timeout(minutes(5), async {
        while let Err(e) = a.dial_with(b.peer_id(), onion.clone(), TorPolicy::Only).await {
            println!("dial failed, retrying: {e}");
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    })
    .await
    .expect("onion service never became reachable");
    let kinds = |s: libp2p_rtc::Status| s.connections.into_iter().filter(|c| c.peer == b.peer_id()).map(|c| c.kind).collect::<Vec<_>>();
    assert_eq!(kinds(a.status().await.unwrap()), vec![ConnectionKind::Tor]);
    let mut a_ch = timeout(minutes(1), a.open_channel(b.peer_id(), "/test/tor/2")).await.unwrap().unwrap();
    let mut b_ch = timeout(minutes(1), b_in.next()).await.unwrap().unwrap();

    // A finds B's clearnet address (identify told it) and moves over; the Tor connection closes.
    timeout(minutes(1), async {
        while kinds(a.status().await.unwrap()) != vec![ConnectionKind::Direct] {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    })
    .await
    .expect("still on Tor");
    // The channel resumed on the direct connection.
    a_ch.send(b"on clearnet").await.unwrap();
    assert_eq!(timeout(minutes(1), b_ch.recv()).await.unwrap().unwrap().unwrap(), b"on clearnet");
}
