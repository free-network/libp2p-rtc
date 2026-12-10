//! The mesh: besides its relays, every node stays connected to a few other peers, so records and
//! relay announcements spread peer to peer, routes exist before an app asks for one, and the
//! network holds together when a relay goes away. We only dial; gossipsub keeps the connections
//! open while the peer is in its mesh and lets the extras idle out.
//!
//! Candidates come from peers on the local network (mDNS), peer records (flooded or from the DHT),
//! announced relays, the DHT routing table, and the [`PeerBook`]: peers we were connected to,
//! which apps persist so a restarted node finds the network even if its bootstrap relays are down.

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use libp2p::multiaddr::Protocol;
use libp2p::{Multiaddr, PeerId};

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
        self.peers.insert(peer, KnownPeer { addrs, last_seen: now() });
        while self.peers.len() > REMEMBER {
            let stalest = self.peers.iter().min_by_key(|(_, p)| p.last_seen).map(|(id, _)| *id).expect("not empty");
            self.peers.remove(&stalest);
        }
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

/// Up to `n` candidates to dial, with the addresses to dial them on (direct ones first), skipping
/// those `skip` names. LAN peers come first, then peers with a public address, then peers behind
/// relays (their circuits cost relay capacity); ties are broken by `seed`, so we don't all pick
/// the same peers. Peers with only private addresses elsewhere are unreachable and left out.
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
            let circuit = |a: &Multiaddr| a.iter().any(|p| p == Protocol::P2pCircuit);
            // Direct before circuits: a mesh link through a relay only lasts as long as its circuit.
            addrs.sort_by_key(|a| (circuit(a), discovery::rank(a)));
            let class = if lan {
                0
            } else if addrs.iter().any(|a| !circuit(a) && discovery::rank(a) == 1) {
                1
            } else if addrs.iter().any(circuit) {
                2
            } else {
                return None;
            };
            let mut h = std::collections::hash_map::DefaultHasher::new();
            (seed, peer).hash(&mut h);
            Some(((class, h.finish()), peer, addrs))
        })
        .collect();
    ranked.sort_by_key(|(key, _, _)| *key);
    ranked.into_iter().take(n).map(|(_, peer, addrs)| (peer, addrs)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(s: &str) -> Multiaddr {
        s.parse().unwrap()
    }

    #[test]
    fn picks_lan_then_public_then_relayed_peers_and_skips_unreachable_ones() {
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
        assert_eq!(order, vec![lan, public, relayed]);
        assert_eq!(picked[1].1, vec![addr("/ip4/203.0.113.7/udp/1/quic-v1"), circuit], "direct first");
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
        for _ in 0..REMEMBER {
            book.seen(PeerId::random(), vec![addr("/ip4/203.0.113.8/tcp/1")]);
        }
        assert_eq!(book.peers.len(), REMEMBER);
        assert!(!book.peers.contains_key(&first), "the stalest goes");
    }
}
