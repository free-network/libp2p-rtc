//! The mesh: besides its relays, every node stays connected to a few other peers, so records and
//! relay announcements spread peer to peer, routes exist before an app asks for one, and the
//! network holds together when a relay goes away. We only dial; gossipsub keeps the connections
//! open while the peer is in its mesh and lets the extras idle out.
//!
//! Candidates come from peers on the local network (mDNS), peer records (flooded or from the DHT),
//! announced relays, the DHT routing table, and the [`PeerBook`]: peers we were connected to,
//! which apps persist so a restarted node finds the network even if its bootstrap relays are down.
//! Peer exchange fills in the rest: on connecting, a node asks the peer for peers from its book
//! ([`PEX_PROTOCOL`]), so a newcomer knows many peers after its first connection.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::time::Duration;

use crate::rt::{SystemTime, UNIX_EPOCH};

use libp2p::multiaddr::Protocol;
use libp2p::{Multiaddr, PeerId, StreamProtocol};

use crate::discovery;

/// Peers we aim to be connected to directly (relays included), by default.
pub(crate) const TARGET: usize = 6;
/// How often we check, and how many mesh dials may be in flight.
pub(crate) const TICK: Duration = Duration::from_secs(30);
pub(crate) const DIALS_AT_ONCE: usize = 3;
/// A peer we couldn't dial, or only reached through a relay, isn't tried again for this long.
pub(crate) const BACKOFF: Duration = Duration::from_secs(30 * 60);
/// The peer book keeps the peers seen most recently, at most this many, with this many addresses.
pub const REMEMBER: usize = 64;
const ADDRS_PER_PEER: usize = 8;
/// Most peers the peer book keeps, and one peer exchange answer brings, per subnet: so one
/// first contact can't fill a newcomer's book with its own nodes (plans/relay-selection.md, §1).
pub(crate) const PER_GROUP: usize = 2;

/// Asks for peers from the other side's [`PeerBook`]; the answer is a [`Peers`] list. Answers are
/// hints, not proof: dials are authenticated against the peer id, so a wrong address costs one
/// failed dial.
pub(crate) const PEX_PROTOCOL: StreamProtocol = StreamProtocol::new("/libp2p-rtc/pex/1");
/// Peer exchange with signed answers: each peer is its own signed peer record (see `discovery`),
/// so nobody can fill a peer book with addresses a peer never claimed. Nodes ask with it when
/// the other side speaks it, and answer both.
pub(crate) const PEX2_PROTOCOL: StreamProtocol = StreamProtocol::new("/libp2p-rtc/pex/2");
/// Peers per answer.
pub(crate) const PEX_PEERS: usize = 16;
pub(crate) type Peers = Vec<(PeerId, Vec<Multiaddr>)>;
/// A `/pex/2` answer: signed peer record envelopes.
pub(crate) type SignedPeers = Vec<serde_bytes::ByteBuf>;

/// Peers we were connected to, and where. Persist it ([`crate::Node::peer_book`]) and pass it back
/// in [`crate::Config::peers`].
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct PeerBook {
    pub peers: HashMap<PeerId, KnownPeer>,
}

#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct KnownPeer {
    /// Best first: relay circuits, public, then private addresses.
    pub addrs: Vec<Multiaddr>,
    /// Unix seconds.
    pub last_seen: u64,
}

impl PeerBook {
    /// Notes that `peer`, which listens on `addrs`, is up; forgets the stalest beyond [`REMEMBER`].
    pub(crate) fn seen(&mut self, peer: PeerId, mut addrs: Vec<Multiaddr>) {
        // Loopback and link-local last, so the cap usually cuts them.
        addrs.sort_by_key(discovery::rank);
        addrs.dedup();
        addrs.truncate(ADDRS_PER_PEER);
        if addrs.is_empty() {
            return;
        }
        let groups = discovery::groups(&addrs);
        self.peers.insert(peer, KnownPeer { addrs, last_seen: now() });
        // Past PER_GROUP peers sharing a subnet with it, the stalest of them goes.
        loop {
            let crowd: Vec<_> =
                self.peers.iter().filter(|(_, k)| !discovery::groups(&k.addrs).is_disjoint(&groups)).map(|(p, k)| (*p, k.last_seen)).collect();
            if crowd.len() <= PER_GROUP {
                break;
            }
            let stalest = crowd.iter().filter(|(p, _)| *p != peer).min_by_key(|(_, seen)| *seen).map(|(p, _)| *p).expect("crowded");
            self.peers.remove(&stalest);
        }
        while self.peers.len() > REMEMBER {
            let stalest = self.peers.iter().min_by_key(|(_, p)| p.last_seen).map(|(id, _)| *id).expect("not empty");
            self.peers.remove(&stalest);
        }
    }
}

impl PeerBook {
    /// What we answer `asker`: the peers seen most recently, without it, on addresses that work
    /// beyond our network (circuits, public and DNS ones).
    pub(crate) fn share(&self, asker: &PeerId) -> Peers {
        let mut known: Vec<_> = self.peers.iter().filter(|(p, _)| *p != asker).collect();
        known.sort_by_key(|(_, k)| std::cmp::Reverse(k.last_seen));
        known
            .into_iter()
            .map(|(p, k)| (*p, k.addrs.iter().filter(|a| discovery::rank(a) <= 1).cloned().collect::<Vec<_>>()))
            .filter(|(_, addrs)| !addrs.is_empty())
            .take(PEX_PEERS)
            .collect()
    }
}

impl PeerBook {
    /// What we answer `asker` on `/pex/2`: the records of the peers seen most recently, without it.
    pub(crate) fn share_signed(&self, asker: &PeerId, records: &HashMap<PeerId, discovery::PeerRecord>) -> SignedPeers {
        let mut known: Vec<_> = self.peers.iter().filter(|(p, _)| *p != asker).collect();
        known.sort_by_key(|(_, k)| std::cmp::Reverse(k.last_seen));
        known
            .into_iter()
            .filter_map(|(p, _)| records.get(p).filter(|r| r.fresh() && !r.signed.is_empty()))
            .take(PEX_PEERS)
            .map(|r| serde_bytes::ByteBuf::from(r.signed.clone()))
            .collect()
    }
}

/// An answer cut to what we asked for: at most [`PEX_PEERS`] peers other than `us`, with at most
/// [`ADDRS_PER_PEER`] addresses each.
pub(crate) fn heard(peers: Peers, us: &PeerId) -> Peers {
    let mut per_group = GroupCount::default();
    peers
        .into_iter()
        .filter(|(p, addrs)| p != us && !addrs.is_empty())
        .filter(|(_, addrs)| per_group.admit(addrs))
        .take(PEX_PEERS)
        .map(|(p, mut addrs)| {
            addrs.truncate(ADDRS_PER_PEER);
            (p, addrs)
        })
        .collect()
}

/// Counts the subnets of the peers one answer brought, to take at most [`PER_GROUP`] per subnet.
#[derive(Default)]
pub(crate) struct GroupCount(HashMap<String, usize>);

impl GroupCount {
    /// Whether a peer at `addrs` still fits, counting it if so. Peers without a public address
    /// have no subnet and always fit.
    pub(crate) fn admit(&mut self, addrs: &[Multiaddr]) -> bool {
        let groups = discovery::groups(addrs);
        if groups.iter().any(|g| self.0.get(g).copied().unwrap_or(0) >= PER_GROUP) {
            return false;
        }
        for g in groups {
            *self.0.entry(g).or_default() += 1;
        }
        true
    }
}

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

/// Where a candidate came from: peers on our LAN are cheapest to reach.
pub(crate) struct Candidate {
    pub peer: PeerId,
    pub addrs: Vec<Multiaddr>,
    pub lan: bool,
}

/// Up to `n` candidates to dial, with the addresses to dial them on, skipping those `skip` names.
/// LAN peers come first, then peers with a public address; ties are broken by `seed`, so we don't
/// all pick the same peers. Never through relay circuits: a mesh link there costs the relay
/// capacity (and the peer its circuit allowance, crowding out the circuits apps need), and never
/// counts as a mesh peer, so a node behind NAT (a browser always) would add one after another.
/// Peers only reachable through relays join the mesh by dialling out. Peers with only private
/// addresses elsewhere are unreachable and left out.
pub(crate) fn pick(
    candidates: impl IntoIterator<Item = Candidate>,
    skip: impl Fn(&PeerId) -> bool,
    n: usize,
    seed: u64,
) -> Vec<(PeerId, Vec<Multiaddr>)> {
    let mut merged: HashMap<PeerId, (Vec<Multiaddr>, bool)> = HashMap::new();
    for c in candidates {
        if skip(&c.peer) {
            continue;
        }
        let (addrs, lan) = merged.entry(c.peer).or_default();
        *lan |= c.lan;
        addrs.extend(c.addrs.into_iter().filter(|a| !addrs.contains(a)).collect::<Vec<_>>());
    }
    let mut ranked: Vec<_> = merged
        .into_iter()
        .filter_map(|(peer, (mut addrs, lan))| {
            addrs.retain(|a| !a.iter().any(|p| p == Protocol::P2pCircuit));
            addrs.sort_by_key(discovery::rank);
            let class = if lan {
                0
            } else if addrs.iter().any(|a| discovery::rank(a) == 1) {
                1
            } else {
                return None;
            };
            let mut h = std::collections::hash_map::DefaultHasher::new();
            (seed, peer).hash(&mut h);
            Some(((class, h.finish()), peer, addrs))
        })
        .collect();
    ranked.sort_by_key(|(key, _, _)| *key);
    // Within LAN and public peers each, subnets the picks don't have yet first.
    let (lan, public): (Vec<_>, Vec<_>) = ranked.into_iter().partition(|((class, _), _, _)| *class == 0);
    let public = discovery::diversify(public, Default::default(), |(_, _, addrs)| discovery::groups(addrs));
    lan.into_iter().chain(public).take(n).map(|(_, peer, addrs)| (peer, addrs)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(s: &str) -> Multiaddr {
        s.parse().unwrap()
    }

    #[test]
    fn peer_book_and_exchange_keep_a_few_peers_per_subnet() {
        let mut book = PeerBook::default();
        let peers: Vec<PeerId> = (0..4).map(|_| PeerId::random()).collect();
        for (i, p) in peers.iter().enumerate() {
            book.seen(*p, vec![addr(&format!("/ip4/65.21.{i}.1/tcp/1"))]);
            std::thread::sleep(Duration::from_millis(1100)); // last_seen is in seconds
        }
        book.seen(PeerId::random(), vec![addr("/ip4/127.0.0.1/tcp/1")]);
        book.seen(PeerId::random(), vec![addr("/ip4/127.0.0.1/tcp/2")]);
        book.seen(PeerId::random(), vec![addr("/ip4/127.0.0.1/tcp/3")]);
        assert_eq!(book.peers.len(), PER_GROUP + 3, "two from 65.21, every loopback peer");
        assert!(book.peers.contains_key(&peers[3]) && book.peers.contains_key(&peers[2]), "the stalest went");

        let mut count = GroupCount::default();
        let answers: Vec<bool> = ["/ip4/65.21.1.1/tcp/1", "/ip4/65.21.2.2/tcp/1", "/ip4/65.21.3.3/tcp/1", "/ip4/10.0.0.1/tcp/1", "/ip4/1.2.3.4/tcp/1"]
            .iter()
            .map(|a| count.admit(&[addr(a)]))
            .collect();
        assert_eq!(answers, vec![true, true, false, true, true]);
    }

    #[test]
    fn picks_lan_then_public_peers_and_never_dials_through_relays() {
        let (lan, public, relayed, private, connected) =
            (PeerId::random(), PeerId::random(), PeerId::random(), PeerId::random(), PeerId::random());
        let relay = PeerId::random();
        let circuit = addr(&format!("/ip4/65.21.82.174/tcp/4001/p2p/{relay}/p2p-circuit"));
        let candidates = vec![
            Candidate { peer: relayed, addrs: vec![circuit.clone()], lan: false },
            Candidate { peer: private, addrs: vec![addr("/ip4/10.1.2.3/tcp/1")], lan: false },
            Candidate { peer: public, addrs: vec![circuit.clone()], lan: false },
            Candidate { peer: public, addrs: vec![addr("/ip4/203.0.113.7/udp/1/quic-v1")], lan: false },
            Candidate { peer: lan, addrs: vec![addr("/ip4/192.168.1.5/tcp/1")], lan: true },
            Candidate { peer: connected, addrs: vec![addr("/ip4/203.0.113.9/tcp/1")], lan: false },
        ];
        let picked = pick(candidates, |p| *p == connected, 10, 7);
        let order: Vec<PeerId> = picked.iter().map(|(p, _)| *p).collect();
        assert_eq!(order, vec![lan, public], "{relayed} is only reachable through a relay");
        assert_eq!(picked[1].1, vec![addr("/ip4/203.0.113.7/udp/1/quic-v1")], "no circuit");
        assert_eq!(pick(Vec::new(), |_| false, 3, 1).len(), 0);
    }

    #[test]
    fn the_peer_book_keeps_the_most_recent_peers_best_addresses_first() {
        let mut book = PeerBook::default();
        let first = PeerId::random();
        book.seen(first, vec![addr("/ip4/127.0.0.1/tcp/1"), addr("/ip4/203.0.113.7/tcp/1"), addr("/ip4/10.0.0.1/tcp/1")]);
        let best_first = vec![addr("/ip4/203.0.113.7/tcp/1"), addr("/ip4/10.0.0.1/tcp/1"), addr("/ip4/127.0.0.1/tcp/1")];
        assert_eq!(book.peers[&first].addrs, best_first);
        book.seen(PeerId::random(), vec![]);
        assert_eq!(book.peers.len(), 1, "no addresses: nothing to remember");
        book.peers.get_mut(&first).unwrap().last_seen = 0;
        for i in 0..REMEMBER {
            book.seen(PeerId::random(), vec![addr(&format!("/ip4/{}.{}.0.1/tcp/1", 20 + i / 200, i % 200))]); // one per subnet
        }
        assert_eq!(book.peers.len(), REMEMBER);
        assert!(!book.peers.contains_key(&first), "the stalest goes");
    }

    #[test]
    fn signed_peer_exchange_passes_on_fresh_records_of_peers_we_saw() {
        let key = libp2p::identity::Keypair::generate_ed25519;
        let (with_record, without, asker) = (key(), PeerId::random(), key());
        let mut book = PeerBook::default();
        for (i, peer) in [with_record.public().to_peer_id(), without, asker.public().to_peer_id()].into_iter().enumerate() {
            book.seen(peer, vec![addr(&format!("/ip4/20{i}.0.113.7/tcp/1"))]);
        }
        let mut records = HashMap::new();
        for k in [&with_record, &asker] {
            let (peer, record) = discovery::verify(&discovery::sign(k, &[addr("/ip4/203.0.113.7/tcp/1")])).unwrap();
            records.insert(peer, record);
        }
        let shared = book.share_signed(&asker.public().to_peer_id(), &records);
        assert_eq!(shared.len(), 1, "not the asker's, and none for a peer without a record");
        let (peer, record) = discovery::verify(&shared[0]).unwrap();
        assert_eq!((peer, record.addrs.len()), (with_record.public().to_peer_id(), 1));
    }

    #[test]
    fn peer_exchange_shares_recent_peers_on_outside_addresses_and_caps_answers() {
        let mut book = PeerBook::default();
        let (asker, lan_only, public) = (PeerId::random(), PeerId::random(), PeerId::random());
        book.seen(asker, vec![addr("/ip4/203.0.113.1/tcp/1")]);
        book.seen(lan_only, vec![addr("/ip4/192.168.1.5/tcp/1"), addr("/ip4/127.0.0.1/tcp/1")]);
        book.seen(public, vec![addr("/ip4/203.0.113.7/tcp/1"), addr("/ip4/10.0.0.1/tcp/1")]);
        assert_eq!(book.share(&asker), vec![(public, vec![addr("/ip4/203.0.113.7/tcp/1")])]);

        let us = PeerId::random();
        let many: Peers = (0..40).map(|i| (PeerId::random(), vec![addr(&format!("/ip4/20.{i}.0.1/tcp/1")); 20])).collect();
        let mut answer = vec![(us, vec![addr("/ip4/203.0.113.9/tcp/1")])];
        answer.extend(many);
        let kept = heard(answer, &us);
        assert_eq!(kept.len(), PEX_PEERS);
        assert!(kept.iter().all(|(p, a)| *p != us && a.len() == ADDRS_PER_PEER));
    }
}
