//! The node picks relays and reserves on them without the app asking.

use std::time::Duration;

use libp2p_rtc::{AutoRelay, Config, Event, Keypair, Multiaddr, Node, RelayLimits};
use tokio::time::timeout;

const T: Duration = Duration::from_secs(30);

fn config() -> Config {
    let _ = tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).try_init();
    let mut config = Config::new(Keypair::generate_ed25519());
    // Tor never reaches the network in tests.
    let dir = std::env::temp_dir().join("libp2p-rtc-tests").join(config.keypair.public().to_peer_id().to_string());
    config.onion = libp2p_rtc::OnionConfig { offline: true, ..libp2p_rtc::OnionConfig::in_dir(dir) };
    // No router port mappings, LAN discovery, mesh or relaying unless a test asks for them.
    (config.upnp, config.mdns, config.mesh_peers, config.relay) = (false, false, 0, None);
    config.dns = false;
    config.listen = vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()];
    config
}

#[tokio::test(flavor = "multi_thread")]
async fn reserves_on_a_bootstrap_relay_and_learns_its_limits() {
    let limits = RelayLimits { max_circuits: 99, ..RelayLimits::default() };
    let mut relay_config = config();
    relay_config.relay = Some(limits.clone());
    relay_config.relay_only_when_reachable = false;
    let (relay, _relay_events) = Node::start(relay_config).await.unwrap();
    let relay_addr: Multiaddr = relay.listen_addrs().await.unwrap().remove(0);
    relay.add_external_addr(relay_addr.iter().take(2).collect()).await.unwrap();

    let mut b_config = config();
    b_config.auto_relay = Some(AutoRelay { bootstrap: vec![relay_addr], reservations: 1, ..AutoRelay::default() });
    let (b, mut b_events) = Node::start(b_config).await.unwrap();
    loop {
        match timeout(T, b_events.recv()).await.expect("never reserved").unwrap() {
            Event::Reserved { relay: r, .. } if r == relay.peer_id() => break,
            _ => {}
        }
    }
    let circuit = format!("/p2p/{}/p2p-circuit/p2p/{}", relay.peer_id(), b.peer_id());
    let addrs = b.addresses().await.unwrap();
    assert!(addrs.iter().any(|a| a.to_string().ends_with(&circuit)), "circuit address published: {addrs:?}");

    // The relay announces itself to newcomers; the book keeps its limits.
    timeout(T, async {
        while b.relay_book().relays.get(&relay.peer_id()).and_then(|r| r.limits.clone()) != Some(limits.clone()) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("relay limits never reached the book");
    let known = &b.relay_book().relays[&relay.peer_id()];
    assert!(known.bootstrap && known.last_reachable > 0);
}

/// Two newcomers within the announcement throttle both hear the relay, long before its next round.
#[tokio::test(flavor = "multi_thread")]
async fn relays_announce_to_newcomers_arriving_together() {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let addr: Multiaddr = format!("/ip4/127.0.0.1/tcp/{port}").parse().unwrap();
    let mut relay_config = config();
    relay_config.listen = vec![addr.clone()];
    relay_config.external_addrs = vec![addr.clone()];
    relay_config.relay = Some(RelayLimits::default());
    relay_config.relay_only_when_reachable = false;
    let (relay, _relay_events) = Node::start(relay_config).await.unwrap();
    let bootstrap = addr.with(libp2p::multiaddr::Protocol::P2p(relay.peer_id()));

    let started = tokio::time::Instant::now();
    let mut nodes = Vec::new();
    for _ in 0..2 {
        let mut c = config();
        c.auto_relay = Some(AutoRelay { bootstrap: vec![bootstrap.clone()], reservations: 1, ..AutoRelay::default() });
        nodes.push(Node::start(c).await.unwrap());
    }
    for (node, events) in &mut nodes {
        loop {
            match timeout(T, events.recv()).await.expect("never heard the relay").unwrap() {
                Event::RelayAnnounced(r) if r.relay == relay.peer_id() => break,
                _ => {}
            }
        }
        assert_eq!(node.status().await.unwrap().relays.len(), 1);
    }
    assert!(started.elapsed() < Duration::from_secs(29), "waited for the 60 s round: {:?}", started.elapsed());
}

/// A node that knows one relay and wants two asks its peers for others, instead of waiting for
/// their next announcement round (60 s).
#[tokio::test(flavor = "multi_thread")]
async fn a_node_short_of_reservations_asks_peers_for_relays() {
    let relay = |port: u16| {
        let addr: Multiaddr = format!("/ip4/127.0.0.1/tcp/{port}").parse().unwrap();
        let mut c = config();
        c.listen = vec![addr.clone()];
        c.external_addrs = vec![addr];
        c.relay = Some(RelayLimits::default());
        c.relay_only_when_reachable = false;
        c
    };
    let port = || std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let (p1, p2) = (port(), port());
    let (r1, _e1) = Node::start(relay(p1)).await.unwrap();
    let (r2, _e2) = Node::start(relay(p2)).await.unwrap();
    let r1_addr: Multiaddr = format!("/ip4/127.0.0.1/tcp/{p1}/p2p/{}", r1.peer_id()).parse().unwrap();
    // R1 hears R2's announcement now; nobody else is there to hear it.
    r2.dial(r1.peer_id(), vec![r1_addr.clone()]).await.unwrap();
    timeout(T, async {
        while !r1.status().await.unwrap().relays.iter().any(|a| a.relay == r2.peer_id()) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("R1 never heard R2");

    let started = tokio::time::Instant::now();
    let mut c = config();
    c.auto_relay = Some(AutoRelay { bootstrap: vec![r1_addr], reservations: 2, ..AutoRelay::default() });
    let (a, mut events) = Node::start(c).await.unwrap();
    loop {
        match timeout(T, events.recv()).await.expect("never reserved on R2").unwrap() {
            Event::Reserved { relay, .. } if relay == r2.peer_id() => break,
            _ => {}
        }
    }
    // Asked R1 right after connecting: well before the 10 s upkeep tick or R2's next round.
    assert!(started.elapsed() < Duration::from_secs(5), "didn't ask, and waited: {:?}", started.elapsed());
    assert_eq!(a.status().await.unwrap().reservations.len(), 2);
}

/// A peer we trust blocks a relay: its flag reaches us, and we avoid the relay too.
#[tokio::test(flavor = "multi_thread")]
async fn a_trusted_peers_flag_makes_us_avoid_a_relay() {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let addr: Multiaddr = format!("/ip4/127.0.0.1/tcp/{port}").parse().unwrap();
    let mut relay_config = config();
    relay_config.listen = vec![addr.clone()];
    relay_config.external_addrs = vec![addr.clone()];
    relay_config.relay = Some(RelayLimits::default());
    relay_config.relay_only_when_reachable = false;
    let (relay, _relay_events) = Node::start(relay_config).await.unwrap();
    let relay_addr = addr.with(libp2p::multiaddr::Protocol::P2p(relay.peer_id()));

    let with_relay = || {
        let mut c = config();
        c.auto_relay = Some(AutoRelay { bootstrap: vec![relay_addr.clone()], reservations: 1, ..AutoRelay::default() });
        c
    };
    let (b, _b_events) = Node::start(with_relay()).await.unwrap();
    let mut a_config = with_relay();
    a_config.trust.insert(b.peer_id(), 100);
    let (a, _a_events) = Node::start(a_config).await.unwrap();
    a.dial(b.peer_id(), b.listen_addrs().await.unwrap()).await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await; // gossipsub learns who's subscribed

    b.block_relay(relay.peer_id(), true).await.unwrap();
    timeout(T, async {
        while a.relay_book().relays.get(&relay.peer_id()).map(|r| r.standing()) != Some(libp2p_rtc::Standing::Avoided) {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("A never heard B's flag");
    let flags = a.flags_against(&relay.peer_id());
    assert_eq!((flags.len(), flags[0].0.flagger, flags[0].0.kind), (1, b.peer_id(), libp2p_rtc::FlagKind::Blocked));

    // B unblocks: its flag is cleared, and A stops avoiding the relay.
    b.block_relay(relay.peer_id(), false).await.unwrap();
    timeout(T, async {
        while a.relay_book().relays.get(&relay.peer_id()).map(|r| r.standing()) == Some(libp2p_rtc::Standing::Avoided) {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("A never heard B take it back");
}

/// A relay that fills up says so (plans/relay-selection.md, §3), with its operator family (§2).
#[tokio::test(flavor = "multi_thread")]
async fn a_full_relay_announces_its_load_and_family() {
    let family = Keypair::generate_ed25519();
    let mut relay_config = config();
    relay_config.relay = Some(RelayLimits { max_reservations: 1, ..RelayLimits::default() });
    relay_config.relay_only_when_reachable = false;
    relay_config.relay_family = Some(family.clone());
    let (relay, _relay_events) = Node::start(relay_config).await.unwrap();
    let relay_addr: Multiaddr = relay.listen_addrs().await.unwrap().remove(0);
    relay.add_external_addr(relay_addr.iter().take(2).collect()).await.unwrap();

    let mut b_config = config();
    b_config.auto_relay = Some(AutoRelay { bootstrap: vec![relay_addr], reservations: 1, ..AutoRelay::default() });
    let (b, _b_events) = Node::start(b_config).await.unwrap();
    // Its one reservation taken, the relay is full; it announces that within the announcement gap.
    timeout(T, async {
        loop {
            if let Some(known) = b.relay_book().relays.get(&relay.peer_id())
                && known.load_now() == libp2p_rtc::Load::Severe
            {
                assert_eq!(known.family, Some(family.public().to_peer_id()));
                return;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("the relay never announced it was full");
}

/// A node has a peer it's directly connected to dial it through its relay; the relay carries the
/// helper's nonce, which counts for it (plans/relay-selection.md, §4).
#[tokio::test(flavor = "multi_thread")]
async fn a_helper_tests_our_reservation_and_the_relay_scores_for_it() {
    let mut relay_config = config();
    relay_config.relay = Some(RelayLimits::default());
    relay_config.relay_only_when_reachable = false;
    let (relay, _relay_events) = Node::start(relay_config).await.unwrap();
    let relay_addr: Multiaddr = relay.listen_addrs().await.unwrap().remove(0);
    relay.add_external_addr(relay_addr.iter().take(2).collect()).await.unwrap();
    let (helper, _helper_events) = Node::start(config()).await.unwrap();
    let helper_addrs = helper.listen_addrs().await.unwrap();

    let mut a_config = config();
    a_config.hole_punching = false; // keep the test circuit relayed
    a_config.auto_relay =
        Some(AutoRelay { bootstrap: vec![relay_addr], reservations: 1, test_every: Some(Duration::from_secs(1)), ..AutoRelay::default() });
    let (a, _a_events) = Node::start(a_config).await.unwrap();
    a.dial(helper.peer_id(), helper_addrs).await.unwrap();
    // Accepting the reservation is one good event; a passed test is another.
    timeout(T * 2, async {
        while b_good(&a, relay.peer_id()) < 1.5 {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("the reservation was never tested");
    // The helper's 64 KiB came through the relay: the reservation's pick counts them.
    timeout(T, async {
        loop {
            let book = a.relay_book();
            let picks = book.decisions.iter().filter(|d| d.kind == "reserve").flat_map(|d| d.picks.iter());
            if picks.filter(|p| p.relay == relay.peer_id()).any(|p| p.bytes.unwrap_or(0) >= 64 * 1024 && p.bytes_per_sec.is_some()) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("the reservation's pick never counted the bytes through the relay");
}

fn b_good(node: &Node, relay: libp2p_rtc::PeerId) -> f64 {
    node.relay_book().relays.get(&relay).map_or(0.0, |k| k.score.good)
}
