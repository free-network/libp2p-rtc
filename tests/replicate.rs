//! Replicator streams on loopback: one publisher, a relay, several subscribers.

use std::time::Duration;

use libp2p_rtc::metering::Terms;
use libp2p_rtc::{Config, Frame, Keypair, Multiaddr, Node, PublishOptions, RelayLimits, ReplicateLimits, Subscription, Ticket};
use tokio::time::timeout;

const T: Duration = Duration::from_secs(20);

fn config() -> Config {
    let _ = tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).try_init();
    let mut config = Config::new(Keypair::generate_ed25519());
    // Tor never reaches the network in tests.
    let dir = std::env::temp_dir().join("libp2p-rtc-tests").join(config.keypair.public().to_peer_id().to_string());
    config.onion = libp2p_rtc::OnionConfig { offline: true, ..libp2p_rtc::OnionConfig::in_dir(dir) };
    (config.upnp, config.mdns, config.mesh_peers, config.relay) = (false, false, 0, None);
    config.dns = false;
    config.listen = vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()];
    config
}

/// A relay that replicates, and the address (with `/p2p`) to publish on.
async fn relay(limits: RelayLimits) -> (Node, Multiaddr) {
    let mut relay_config = config();
    relay_config.relay = Some(limits);
    relay_config.relay_only_when_reachable = false;
    let (relay, _events) = Node::start(relay_config).await.unwrap();
    let addr = relay.listen_addrs().await.unwrap().remove(0);
    (relay, addr)
}

/// Relay limits with credit to spare: only the metering test runs out.
fn generous() -> RelayLimits {
    RelayLimits { terms: Terms { free_allowance: 1 << 30, ..Terms::default() }, ..RelayLimits::default() }
}

async fn node() -> Node {
    Node::start(config()).await.unwrap().0
}

async fn publish(node: &Node, relay: &Multiaddr) -> libp2p_rtc::Publication {
    let options = PublishOptions { candidates: vec![relay.clone()], ..PublishOptions::default() };
    timeout(T, node.publish(options)).await.expect("timed out").unwrap()
}

async fn subscribe(node: &Node, ticket: &Ticket) -> Subscription {
    timeout(T, node.subscribe(ticket)).await.expect("timed out").unwrap()
}

async fn next(sub: &mut Subscription) -> Option<Frame> {
    timeout(T, sub.next()).await.expect("timed out").map(|f| f.unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn every_subscriber_gets_every_frame_in_order() {
    let (_relay, relay_addr) = relay(generous()).await;
    let publisher = node().await;
    let mut publication = publish(&publisher, &relay_addr).await;
    let ticket = Ticket::decode(&publication.ticket().encode()).unwrap();
    assert_eq!(ticket.relays, vec![relay_addr.clone()]);

    let listeners = [node().await, node().await, node().await];
    let mut readers = Vec::new();
    for listener in &listeners {
        let mut sub = subscribe(listener, &ticket).await;
        readers.push(tokio::spawn(async move {
            for i in 0..100u32 {
                assert_eq!(next(&mut sub).await, Some(Frame::Data(i.to_be_bytes().to_vec())));
            }
            assert_eq!(next(&mut sub).await, None, "the publisher's close ends the stream");
        }));
    }
    for i in 0..100u32 {
        publication.send(&i.to_be_bytes()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(2)).await; // live: paced, like audio frames
    }
    publication.close();
    for reader in readers {
        reader.await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slow_subscriber_loses_frames_and_slows_nobody() {
    let (_relay, relay_addr) = relay(generous()).await;
    let publisher = node().await;
    let mut publication = publish(&publisher, &relay_addr).await;
    let ticket = publication.ticket();
    let (fast_node, slow_node) = (node().await, node().await);
    let mut fast = subscribe(&fast_node, &ticket).await;
    let mut slow = subscribe(&slow_node, &ticket).await;

    // 32 MiB in 32 KiB frames: far beyond what the slow subscriber's buffers hold.
    const FRAMES: u32 = 1024;
    // The fast one keeps up: under a loaded test machine it may lose a frame or two, no more.
    let reading = tokio::spawn(async move {
        let (mut got, mut lost) = (0u32, 0u64);
        while u64::from(got) + lost < u64::from(FRAMES) {
            match next(&mut fast).await {
                Some(Frame::Data(_)) => got += 1,
                Some(Frame::Gap(n)) => lost += n,
                other => panic!("the fast subscriber got {other:?} after {got} frames"),
            }
        }
        assert!(lost <= u64::from(FRAMES) / 50, "the fast subscriber lost {lost} of {FRAMES} frames");
    });
    let frame = |i: u32| [&i.to_be_bytes()[..], &[0u8; 32 * 1024 - 4]].concat();
    timeout(T, async {
        for i in 0..FRAMES {
            publication.send(&frame(i)).await.unwrap();
            tokio::time::sleep(Duration::from_millis(2)).await; // ~16 MB/s, paced
        }
    })
    .await
    .expect("the publisher was held back");
    timeout(T, reading).await.expect("timed out").unwrap();

    // The slow one reads now: frames, a gap where the relay dropped some, and the latest ones.
    publication.close();
    let (mut data, mut lost) = (0u64, 0u64);
    while let Some(frame) = next(&mut slow).await {
        match frame {
            Frame::Data(_) => data += 1,
            Frame::Gap(n) => lost += n,
            Frame::Header(_) => unreachable!("no header set"),
        }
    }
    assert!(lost > 0, "the slow subscriber lost frames");
    assert_eq!(data + lost, u64::from(FRAMES), "every frame arrived or was counted as lost");
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_ticket_opens_the_stream() {
    let (_relay, relay_addr) = relay(generous()).await;
    let publisher = node().await;
    let mut publication = publish(&publisher, &relay_addr).await;
    let listener = node().await;

    let unknown = Ticket { id: [0; 16], ..publication.ticket() };
    let error = timeout(T, listener.subscribe(&unknown)).await.expect("timed out").err().expect("no such stream");
    assert!(error.to_string().contains("unknown"), "{error}");

    let wrong_key = Ticket { key: [0; 32], ..publication.ticket() };
    let mut sub = subscribe(&listener, &wrong_key).await;
    publication.send(b"secret").await.unwrap();
    let error = timeout(T, sub.next()).await.expect("timed out").unwrap().expect_err("can't decrypt");
    assert!(error.to_string().contains("wrong key"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_publisher_takes_its_stream_back_after_a_break() {
    let (relay, relay_addr) = relay(generous()).await;
    let publisher = node().await;
    let mut publication = publish(&publisher, &relay_addr).await;
    let listener = node().await;
    let mut sub = subscribe(&listener, &publication.ticket()).await;
    publication.send(b"before").await.unwrap();
    assert_eq!(next(&mut sub).await, Some(Frame::Data(b"before".to_vec())));

    // The relay drops the publisher; within the grace period it creates the stream again.
    relay.disconnect(publisher.peer_id()).await.unwrap();
    let tickets = publication.tickets();
    timeout(T, async {
        loop {
            let _ = publication.send(b"again").await;
            match timeout(Duration::from_millis(200), sub.next()).await {
                Ok(Some(Ok(Frame::Data(d)))) if d == b"again" => break,
                Ok(Some(Ok(_))) | Err(_) => {}
                other => panic!("subscription ended: {other:?}"),
            }
        }
    })
    .await
    .expect("the stream never came back");
    assert!(!tickets.has_changed().unwrap(), "same relay, same ticket");
}

#[tokio::test(flavor = "multi_thread")]
async fn subscribers_pay_for_what_they_receive() {
    // 256 KiB free, then proof-of-work at 4 KiB per expected hash.
    let terms = Terms { free_allowance: 256 * 1024, pow_bytes_per_hash: 4096, ..Terms::default() };
    let (relay, relay_addr) = relay(RelayLimits { terms, ..RelayLimits::default() }).await;
    let publisher = node().await;
    let mut publication = publish(&publisher, &relay_addr).await;
    let listener = node().await;
    let mut sub = subscribe(&listener, &publication.ticket()).await;

    // 4 MiB in 16 KiB frames, slowly enough that the subscriber keeps up, paying as it goes.
    let frame = vec![1u8; 16 * 1024];
    let sending = tokio::spawn(async move {
        for _ in 0..256 {
            publication.send(&frame).await.unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        publication.close();
    });
    let mut data = 0u64;
    while let Some(frame) = next(&mut sub).await {
        if let Frame::Data(_) = frame {
            data += 1;
        }
    }
    sending.await.unwrap();
    // The allowance covers 16 frames; paying when credit runs low keeps the rest coming.
    assert!(data > 32, "delivery went on past the free allowance once paid: {data} frames");
    let ledger = relay.ledger();
    let account = |peer| ledger.accounts.get(&peer).cloned().unwrap_or_default();
    assert!(account(listener.peer_id()).replicated > 256 * 1024, "the relay charged the subscriber");
    assert!(account(listener.peer_id()).pow_credit > 0, "the subscriber paid with proof-of-work");
    assert!(account(publisher.peer_id()).replicated > 0, "and the publisher for its upload");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_moves_to_another_relay_when_its_relay_goes_away() {
    let ((a, a_addr), (_b, b_addr)) = (relay(generous()).await, relay(generous()).await);
    let publisher = node().await;
    let options = PublishOptions { relays: 1, candidates: vec![a_addr.clone(), b_addr.clone()], ..PublishOptions::default() };
    let mut publication = timeout(T, publisher.publish(options)).await.expect("timed out").unwrap();
    assert_eq!(publication.ticket().relays, vec![a_addr]);
    let mut tickets = publication.tickets();

    a.shutdown().await;
    // The publisher notices with its next frame, and moves on.
    let moved = timeout(T, async {
        loop {
            publication.send(b"anyone?").await.unwrap();
            if let Ok(Ok(())) = timeout(Duration::from_millis(200), tickets.changed()).await {
                return tickets.borrow_and_update().clone();
            }
        }
    })
    .await
    .expect("the stream never moved");
    assert_eq!(moved.relays, vec![b_addr]);

    let listener = node().await;
    let mut sub = subscribe(&listener, &moved).await;
    publication.send(b"on the new relay").await.unwrap();
    // Probes still queued at the publisher may reach the new relay after we joined: skip them.
    loop {
        match next(&mut sub).await {
            Some(Frame::Data(d)) if d == b"anyone?" => {}
            other => break assert_eq!(other, Some(Frame::Data(b"on the new relay".to_vec()))),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn subscribers_switch_relays_by_themselves_when_the_stream_has_two() {
    let ((a, a_addr), (b, b_addr)) = (relay(generous()).await, relay(generous()).await);
    let publisher = node().await;
    let options = PublishOptions { relays: 2, candidates: vec![a_addr.clone(), b_addr.clone()], ..PublishOptions::default() };
    let mut publication = timeout(T, publisher.publish(options)).await.expect("timed out").unwrap();
    let ticket = publication.ticket();
    assert_eq!(ticket.relays, vec![a_addr, b_addr]);
    let listener = node().await;
    let mut sub = subscribe(&listener, &ticket).await; // on a random one of the two
    publication.send(b"first").await.unwrap();
    assert_eq!(next(&mut sub).await, Some(Frame::Data(b"first".to_vec())));

    // Take away the relay it's on.
    let on_a = listener.status().await.unwrap().connections.iter().any(|c| c.peer == a.peer_id());
    if on_a { a.shutdown().await } else { b.shutdown().await }
    timeout(T, async {
        loop {
            publication.send(b"through the other").await.unwrap();
            match timeout(Duration::from_millis(200), sub.next()).await {
                Ok(Some(Ok(Frame::Data(d)))) if d == b"through the other" => break,
                Ok(Some(Ok(_))) | Err(_) => {}
                other => panic!("subscription ended: {other:?}"),
            }
        }
    })
    .await
    .expect("the subscriber never got frames through the other relay");
}

#[tokio::test(flavor = "multi_thread")]
async fn publishers_use_their_reserved_relay_by_themselves() {
    let (relay, relay_addr) = relay(generous()).await;
    // A relay only takes reservations with a confirmed external address; on loopback, its listen address.
    relay.add_external_addr(relay_addr.iter().take(2).collect()).await.unwrap();
    let publisher = node().await;
    timeout(T, publisher.reserve(relay_addr.clone())).await.expect("timed out").unwrap();
    let mut publication = timeout(T, publisher.publish(PublishOptions::default())).await.expect("timed out").unwrap();
    assert_eq!(publication.ticket().relays, vec![relay_addr]);

    let listener = node().await;
    let mut sub = subscribe(&listener, &publication.ticket()).await;
    publication.send(b"hello").await.unwrap();
    assert_eq!(next(&mut sub).await, Some(Frame::Data(b"hello".to_vec())));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_publisher_learns_who_subscribes_and_leaves() {
    let (_relay, relay_addr) = relay(generous()).await;
    let publisher = node().await;
    let mut publication = publish(&publisher, &relay_addr).await;
    let subscribers = publication.subscribers();
    let until = |want: Vec<libp2p_rtc::PeerId>| {
        let mut subscribers = subscribers.clone();
        async move {
            let want: std::collections::HashSet<_> = want.into_iter().collect();
            timeout(T, subscribers.wait_for(|set| *set == want)).await.expect("timed out").unwrap();
        }
    };

    let (a, b) = (node().await, node().await);
    let sub_a = subscribe(&a, &publication.ticket()).await;
    until(vec![a.peer_id()]).await;
    let _sub_b = subscribe(&b, &publication.ticket()).await;
    until(vec![a.peer_id(), b.peer_id()]).await;

    // A subscription notices it was dropped when the next frame comes.
    drop(sub_a);
    for i in 0..5u32 {
        publication.send(&i.to_be_bytes()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    until(vec![b.peer_id()]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn new_subscribers_get_the_header_first() {
    let (_relay, relay_addr) = relay(generous()).await;
    let publisher = node().await;
    let mut publication = publish(&publisher, &relay_addr).await;
    let ticket = publication.ticket();
    publication.set_header(b"codec v1").await.unwrap();
    publication.send(b"frame 0").await.unwrap();

    let early = node().await;
    let mut sub = subscribe(&early, &ticket).await;
    // A newer header reaches current subscribers, and replaces it for those who come later.
    publication.set_header(b"codec v2").await.unwrap();
    publication.send(b"frame 1").await.unwrap();
    let mut seen = Vec::new();
    loop {
        match next(&mut sub).await.expect("ended early") {
            Frame::Data(d) if d == b"frame 1" => break,
            // Sending returns before the relay has it: frame 0 may come after the subscription.
            Frame::Data(d) if d == b"frame 0" => {}
            other => seen.push(other),
        }
    }
    assert_eq!(seen, vec![Frame::Header(b"codec v1".to_vec()), Frame::Header(b"codec v2".to_vec())]);
    let late = node().await;
    let mut late_sub = subscribe(&late, &ticket).await;
    assert_eq!(next(&mut late_sub).await, Some(Frame::Header(b"codec v2".to_vec())));
    publication.send(b"frame 2").await.unwrap();
    assert_eq!(next(&mut late_sub).await, Some(Frame::Data(b"frame 2".to_vec())));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mirror_relay_copies_the_stream_from_the_one_we_upload_to() {
    let ((a, a_addr), (b, b_addr)) = (relay(generous()).await, relay(generous()).await);
    let publisher = node().await;
    let options = PublishOptions { relays: 1, candidates: vec![a_addr.clone(), b_addr.clone()], mirrors: 1, ..PublishOptions::default() };
    let mut publication = timeout(T, publisher.publish(options)).await.expect("timed out").unwrap();
    let ticket = publication.ticket();
    assert_eq!(ticket.relays, vec![a_addr.clone(), b_addr.clone()], "the mirror is in the ticket");
    publication.set_header(b"setup").await.unwrap();

    // Listen on the mirror only: everything there came through A.
    let listener = node().await;
    let on_b = Ticket { relays: vec![b_addr], ..ticket.clone() };
    let mut sub = subscribe(&listener, &on_b).await;
    let mut subscribers = publication.subscribers();
    timeout(T, subscribers.wait_for(|s| s.contains(&listener.peer_id()))).await.expect("the publisher hears of it").unwrap();
    assert!(!publication.subscribers().borrow().contains(&b.peer_id()), "the mirror isn't a listener");
    for i in 0..20u32 {
        publication.send(&i.to_be_bytes()).await.unwrap();
    }
    // The header reached the mirror (it was set after the mirror subscribed) and so the listener.
    assert_eq!(next(&mut sub).await, Some(Frame::Header(b"setup".to_vec())));
    let mut got = Vec::new();
    while got.len() < 20 {
        match next(&mut sub).await.expect("ended early") {
            Frame::Data(d) => got.push(u32::from_be_bytes(d.try_into().unwrap())),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(got, (0..20).collect::<Vec<_>>());
    drop(a);

    publication.close();
    assert_eq!(next(&mut sub).await, None, "the end reaches the mirror's subscribers");
}

/// A relay node listens to a stream it carries itself through the ticket's other relay: a node
/// can't dial itself. Found by the chaos lab (plans/chaos-net.md).
#[tokio::test(flavor = "multi_thread")]
async fn a_relay_listens_through_the_tickets_other_relay() {
    let ((a, a_addr), (_b, b_addr)) = (relay(generous()).await, relay(generous()).await);
    let publisher = node().await;
    let options = PublishOptions { relays: 1, candidates: vec![a_addr.clone(), b_addr.clone()], mirrors: 1, ..PublishOptions::default() };
    let mut publication = timeout(T, publisher.publish(options)).await.expect("timed out").unwrap();
    let ticket = publication.ticket();
    assert_eq!(ticket.relays.len(), 2);
    for _ in 0..5 {
        // Whichever relay it starts at, A never dials itself.
        // (A is a relay of the stream's, so the publisher doesn't list it as a listener.)
        let mut sub = subscribe(&a, &ticket).await;
        let heard = async {
            loop {
                publication.send(b"hi").await.unwrap();
                if let Ok(frame) = timeout(Duration::from_millis(200), sub.next()).await {
                    return frame.map(|f| f.unwrap());
                }
            }
        };
        assert_eq!(timeout(T, heard).await.expect("A hears the stream"), Some(Frame::Data(b"hi".to_vec())));
    }
    let only_a = Ticket { relays: vec![a_addr], ..ticket };
    let err = timeout(T, a.subscribe(&only_a)).await.expect("timed out").err().expect("no relay but itself");
    assert!(err.to_string().contains("only relay is this node"), "{err}");
}

/// Spore's first tune-in: a fresh listener node with auto-relay on the stream's relay subscribes at
/// once, and opens a channel to the broadcaster (reachable through the relay) to say it listens.
#[tokio::test(flavor = "multi_thread")]
async fn a_fresh_listener_keeps_hearing_the_stream() {
    let (relay, relay_addr) = relay(generous()).await;
    relay.add_external_addr(relay_addr.iter().take(2).collect()).await.unwrap();
    let publisher = node().await;
    let mut presence = publisher.accept("/test/presence/1").unwrap();
    tokio::spawn(async move { while let Some(_ch) = presence.next().await {} });
    let circuit = timeout(T, publisher.reserve(relay_addr.clone())).await.unwrap().unwrap();
    let mut publication = publish(&publisher, &relay_addr).await;
    let ticket = publication.ticket();
    let sending = tokio::spawn(async move {
        for i in 0u32.. {
            if publication.send(&i.to_be_bytes()).await.is_err() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });

    let mut listener_config = config();
    listener_config.listen = vec!["/ip4/127.0.0.1/tcp/0".parse().unwrap()];
    listener_config.auto_relay = Some(libp2p_rtc::AutoRelay { bootstrap: vec![relay_addr.clone()], ..Default::default() });
    let (listener, _events) = Node::start(listener_config).await.unwrap();
    let mut sub = subscribe(&listener, &ticket).await;
    let hint_addrs = vec![circuit];
    let presence = async {
        listener.dial(publisher.peer_id(), hint_addrs).await.unwrap();
        listener.open_channel(publisher.peer_id(), "/test/presence/1").await.unwrap()
    };
    let _presence = timeout(T, presence).await.unwrap();
    // 5 s of 20 ms frames: they keep coming.
    let started = tokio::time::Instant::now();
    let mut frames = 0;
    while started.elapsed() < Duration::from_secs(5) {
        match timeout(Duration::from_secs(2), sub.next()).await {
            Ok(Some(Ok(Frame::Data(_)))) => frames += 1,
            Ok(Some(Ok(_))) => {}
            Ok(other) => panic!("subscription ended after {frames} frames: {other:?}"),
            Err(_) => panic!("silence after {frames} frames"),
        }
    }
    assert!(frames > 150, "{frames} frames in 5 s");
    sending.abort();
}

/// A listener that owes the relay more than one payment covers (Spore listeners keep their
/// identity, and pay for what they receive) still gets the stream once it has paid.
#[tokio::test(flavor = "multi_thread")]
async fn a_listener_in_debt_pays_it_off_and_keeps_listening() {
    let listener_config = config();
    let listener_id = listener_config.keypair.public().to_peer_id();
    let terms = Terms { free_allowance: 256 * 1024, pow_bytes_per_hash: 64 * 1024, ..Terms::default() };
    let mut relay_config = config();
    relay_config.relay = Some(RelayLimits { terms, ..RelayLimits::default() });
    relay_config.relay_only_when_reachable = false;
    // 200 MiB taken before: more than the 64 MiB a payment used to buy.
    relay_config.ledger.accounts.entry(listener_id).or_default().replicated = 200 * 1024 * 1024;
    let (relay, _events) = Node::start(relay_config).await.unwrap();
    let relay_addr = relay.listen_addrs().await.unwrap().remove(0);
    let publisher = node().await;
    let mut publication = publish(&publisher, &relay_addr).await;
    let ticket = publication.ticket();
    publication.set_header(b"codec").await.unwrap();
    let sending = tokio::spawn(async move {
        for i in 0u32.. {
            if publication.send(&i.to_be_bytes()).await.is_err() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    let (listener, _events) = Node::start(listener_config).await.unwrap();
    let mut sub = subscribe(&listener, &ticket).await;
    // Frames start once it has paid, the header (held back while it was out of credit) first,
    // and then keep coming.
    let first = timeout(T, async {
        loop {
            match sub.next().await {
                Some(Ok(Frame::Gap(_))) => {}
                other => return other.map(|f| f.unwrap()),
            }
        }
    });
    assert_eq!(first.await.expect("never heard the stream"), Some(Frame::Header(b"codec".to_vec())));
    for _ in 0..100 {
        match timeout(Duration::from_secs(2), sub.next()).await {
            Ok(Some(Ok(_))) => {}
            other => panic!("the stream stopped: {other:?}"),
        }
    }
    sending.abort();
    drop(relay);
}

/// A relay cuts a publisher that stays out of credit, instead of taking its frames into nothing:
/// the publisher moves to another relay with a new ticket, and subscribers on the old relay
/// aren't told the stream ended (they look for it on the ticket's other relays).
#[tokio::test(flavor = "multi_thread")]
async fn a_publisher_that_does_not_pay_moves_to_another_relay() {
    // 64 KiB free, cut after 1 s without paying.
    let terms = Terms { free_allowance: 64 * 1024, ..Terms::default() };
    let replicate = Some(ReplicateLimits { unpaid_grace: Duration::from_secs(1), ..ReplicateLimits::default() });
    let (tight, tight_addr) = relay(RelayLimits { terms, replicate, ..RelayLimits::default() }).await;
    let (good, good_addr) = relay(generous()).await;
    // This hour's proof-of-work budget for the tight relay is spent: nobody here can pay it.
    let broke = || async {
        let mut config = config();
        config.ledger.accounts.entry(tight.peer_id()).or_default().pow_hour =
            (libp2p_rtc::metering::unix_hour(), libp2p_rtc::metering::POW_BUDGET);
        Node::start(config).await.unwrap().0
    };
    let publisher = broke().await;
    let options = PublishOptions { candidates: vec![tight_addr, good_addr], canary_every: None, ..PublishOptions::default() };
    let mut publication = timeout(T, publisher.publish(options)).await.expect("timed out").unwrap();
    let first = publication.ticket();
    assert!(first.relays.iter().all(|a| a.to_string().ends_with(&tight.peer_id().to_string())), "starts on the first candidate");
    let mut tickets = publication.tickets();
    let listener = broke().await;
    let mut sub = subscribe(&listener, &first).await;
    let sending = tokio::spawn(async move {
        let frame = vec![1u8; 16 * 1024];
        loop {
            if publication.send(&frame).await.is_err() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });

    let moved = timeout(T, async {
        loop {
            tickets.changed().await.unwrap();
            let ticket = tickets.borrow().clone();
            if ticket.relays.iter().any(|a| a.to_string().ends_with(&good.peer_id().to_string())) {
                return ticket;
            }
        }
    })
    .await
    .expect("the publisher stayed on the relay that cut it");
    // The old relay closed its subscriber's stream without END: the subscription goes on.
    let drained = timeout(Duration::from_secs(3), async { while let Some(_frame) = sub.next().await {} }).await;
    assert!(drained.is_err(), "the subscription ended instead of looking for the stream elsewhere");
    // On the new ticket, the stream plays.
    let late = node().await;
    let mut sub = subscribe(&late, &moved).await;
    loop {
        match next(&mut sub).await {
            Some(Frame::Data(_)) => break,
            Some(_) => {}
            None => panic!("the stream ended on its new relay"),
        }
    }
    sending.abort();
}
