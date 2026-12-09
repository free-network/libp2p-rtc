//! Tor transport and onion-only mode. The live test needs the Tor network:
//! `cargo test --features tor --test tor -- --ignored --nocapture` (takes a few minutes).
#![cfg(feature = "tor")]

use std::path::PathBuf;
use std::time::Duration;

use libp2p_rtc::{Config, Error, Keypair, Node, OnionConfig};
use tokio::time::timeout;

fn onion_config(name: &str) -> OnionConfig {
    let dir: PathBuf = std::env::temp_dir().join(format!("libp2p-rtc-test-{}-{name}", std::process::id()));
    OnionConfig { state_dir: dir.join("state"), cache_dir: dir.join("cache"), nickname: name.into(), port: 4001, config_file: None }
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
