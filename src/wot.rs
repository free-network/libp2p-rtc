//! The web of trust (plans/trust.md, layer 2): whom the node's user trusts to judge relays, and
//! whom those peers trust, so their opinions of relays can count (layer 3).
//!
//! A trust edge is a signed statement "I trust peer Y, this much". The user sets ours (rtc-node's
//! admin UI and `trust.json`; never an app). We learn the edges of the peers we trust by asking
//! them on [`EXCHANGE_PROTOCOL`]. A peer shows its edges only to a peer that proves it trusts it:
//! the request carries the asker's signed edge to the responder. So a user's graph is visible to
//! the people who chose to trust them, and the walk still reaches 2 hops.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use libp2p::core::signed_envelope::SignedEnvelope;
use libp2p::identity::Keypair;
use libp2p::{PeerId, StreamProtocol};
use serde::{Deserialize, Serialize};

use crate::rt::{SystemTime, UNIX_EPOCH};

/// Request: the asker's signed edge to the responder. Answer: the responder's own signed edges,
/// or none if the asker's edge doesn't check out.
pub(crate) const EXCHANGE_PROTOCOL: StreamProtocol = StreamProtocol::new("/libp2p-rtc/trust-exchange/1");
const DOMAIN: &str = "libp2p-rtc-trust";
const PAYLOAD_TYPE: &[u8] = b"/libp2p-rtc/trust/1";
/// Our edges are signed for this long, and signed again at every start and change.
const EDGE_LIFETIME: Duration = Duration::from_secs(365 * 24 * 60 * 60);
/// Tolerated clock skew for edges from the future.
const SKEW: Duration = Duration::from_secs(60 * 60);
/// How often we ask the peers we trust for their edges.
pub(crate) const REFETCH: Duration = Duration::from_secs(10 * 60);
/// A second hop counts for this share of the product of the two weights.
const SECOND_HOP: f64 = 0.5;
/// Most edges we keep from one peer.
const MAX_EDGES: usize = 256;
/// Most a weight can be.
pub const MAX_WEIGHT: u8 = 100;

/// "`truster` trusts `trusted` to judge relays, `weight` out of [`MAX_WEIGHT`]", signed by `truster`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrustEdge {
    pub truster: PeerId,
    pub trusted: PeerId,
    pub weight: u8,
    /// Unix seconds.
    pub issued: u64,
    pub expires: u64,
}

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

fn sign(key: &Keypair, trusted: PeerId, weight: u8) -> Vec<u8> {
    let issued = now();
    let edge = TrustEdge { truster: key.public().to_peer_id(), trusted, weight, issued, expires: issued + EDGE_LIFETIME.as_secs() };
    let payload = serde_json::to_vec(&edge).expect("trust edges serialize");
    SignedEnvelope::new(key, DOMAIN.into(), PAYLOAD_TYPE.to_vec(), payload).expect("ed25519 keys sign").into_protobuf_encoding()
}

/// A valid edge: signed by its truster, a weight in range, not expired, not from the future.
pub(crate) fn verify(bytes: &[u8]) -> Result<TrustEdge, String> {
    let envelope = SignedEnvelope::from_protobuf_encoding(bytes).map_err(|e| e.to_string())?;
    let (payload, key) = envelope.payload_and_signing_key(DOMAIN.into(), PAYLOAD_TYPE).map_err(|e| e.to_string())?;
    let edge: TrustEdge = serde_json::from_slice(payload).map_err(|e| e.to_string())?;
    let now = now();
    if key.to_peer_id() != edge.truster {
        return Err("not signed by its truster".into());
    }
    if !(1..=MAX_WEIGHT).contains(&edge.weight) || edge.truster == edge.trusted {
        return Err("bad weight, or trusting itself".into());
    }
    if edge.expires < now || edge.issued > now + SKEW.as_secs() {
        return Err("expired, or from the future".into());
    }
    Ok(edge)
}

/// The trust graph as far as we see it (see [`crate::Node::trust`]).
#[derive(Debug, Clone, Default, Serialize)]
pub struct TrustGraph {
    /// Whom our user trusts, and how much.
    pub trusted: BTreeMap<PeerId, u8>,
    /// How much each peer counts for us, 0 to 1: a direct edge its weight, a second hop
    /// [`SECOND_HOP`] of the product. Peers beyond 2 hops don't count.
    pub weights: BTreeMap<PeerId, f64>,
    /// Every edge we know: ours and those the peers we trust gave us.
    pub edges: Vec<TrustEdge>,
}

/// Our trust edges and what the peers we trust told us of theirs.
#[derive(Default)]
pub(crate) struct Wot {
    key: Option<Keypair>,
    trusted: BTreeMap<PeerId, u8>,
    /// Our edges, signed, by trusted peer.
    signed: HashMap<PeerId, Vec<u8>>,
    /// The edges of each peer we trust, as it last answered.
    learned: HashMap<PeerId, Vec<TrustEdge>>,
}

impl Wot {
    pub(crate) fn new(key: Keypair, trusted: BTreeMap<PeerId, u8>) -> Wot {
        let mut wot = Wot { key: Some(key), ..Wot::default() };
        for (peer, weight) in trusted {
            wot.set(peer, Some(weight));
        }
        wot
    }

    fn us(&self) -> Option<PeerId> {
        self.key.as_ref().map(|k| k.public().to_peer_id())
    }

    /// Trusts `peer` with `weight` (1 to [`MAX_WEIGHT`]), or stops trusting it.
    pub(crate) fn set(&mut self, peer: PeerId, weight: Option<u8>) {
        let Some(key) = &self.key else { return };
        match weight.filter(|w| (1..=MAX_WEIGHT).contains(w)) {
            Some(weight) if Some(peer) != self.us() => {
                self.signed.insert(peer, sign(key, peer, weight));
                self.trusted.insert(peer, weight);
            }
            _ => {
                self.signed.remove(&peer);
                self.trusted.remove(&peer);
                self.learned.remove(&peer);
            }
        }
    }

    pub(crate) fn trusted(&self) -> Vec<PeerId> {
        self.trusted.keys().copied().collect()
    }

    /// Our signed edge to `peer`: what we show it to get its edges.
    pub(crate) fn edge_to(&self, peer: &PeerId) -> Option<Vec<u8>> {
        self.signed.get(peer).cloned()
    }

    /// What we answer `asker`: our edges, if `proof` is its valid edge to us.
    pub(crate) fn answer(&self, asker: PeerId, proof: &[u8]) -> Vec<Vec<u8>> {
        match verify(proof) {
            Ok(edge) if edge.truster == asker && Some(edge.trusted) == self.us() => self.signed.values().cloned().collect(),
            _ => Vec::new(),
        }
    }

    /// `from`'s answer: its whole set of edges, replacing what it told us before. Only from peers
    /// we trust, and only edges it signed itself.
    pub(crate) fn learn(&mut self, from: PeerId, answer: &[Vec<u8>]) {
        if !self.trusted.contains_key(&from) {
            return;
        }
        let edges = answer.iter().filter_map(|b| verify(b).ok()).filter(|e| e.truster == from).take(MAX_EDGES).collect();
        self.learned.insert(from, edges);
    }

    /// How much each peer within 2 hops counts for us, 0 to 1.
    pub(crate) fn weights(&self) -> BTreeMap<PeerId, f64> {
        let us = self.us();
        let mut weights: BTreeMap<PeerId, f64> = BTreeMap::new();
        for (peer, weight) in &self.trusted {
            let direct = f64::from(*weight) / f64::from(MAX_WEIGHT);
            let entry = weights.entry(*peer).or_default();
            *entry = entry.max(direct);
            for edge in self.learned.get(peer).into_iter().flatten().filter(|e| Some(e.trusted) != us) {
                let second = direct * f64::from(edge.weight) / f64::from(MAX_WEIGHT) * SECOND_HOP;
                let entry = weights.entry(edge.trusted).or_default();
                *entry = entry.max(second);
            }
        }
        weights
    }

    pub(crate) fn graph(&self) -> TrustGraph {
        let ours = self.signed.values().filter_map(|b| verify(b).ok());
        let theirs = self.learned.values().flatten().cloned();
        TrustGraph { trusted: self.trusted.clone(), weights: self.weights(), edges: ours.chain(theirs).collect() }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edges_check_out_and_weigh_up_to_two_hops() {
        let (us, friend, stranger) = (Keypair::generate_ed25519(), Keypair::generate_ed25519(), Keypair::generate_ed25519());
        let (friend_id, stranger_id) = (friend.public().to_peer_id(), stranger.public().to_peer_id());
        let far = PeerId::random();
        let mut wot = Wot::new(us.clone(), BTreeMap::from([(friend_id, 80)]));

        // The friend shows its edges only to us with our edge to it; a stranger's proof fails.
        let mut friends = Wot::new(friend.clone(), BTreeMap::from([(stranger_id, 50), (us.public().to_peer_id(), 100)]));
        assert!(friends.answer(stranger_id, &wot.edge_to(&friend_id).unwrap()).is_empty(), "someone else's proof");
        let answer = friends.answer(us.public().to_peer_id(), &wot.edge_to(&friend_id).unwrap());
        assert_eq!(answer.len(), 2);
        // A forged edge (signed by the stranger, claiming the friend) is dropped.
        let forged = sign(&stranger, far, 100);
        wot.learn(friend_id, &[answer, vec![forged]].concat());

        let weights = wot.weights();
        assert!((weights[&friend_id] - 0.8).abs() < 1e-9);
        assert!((weights[&stranger_id] - 0.8 * 0.5 * 0.5).abs() < 1e-9, "second hop: 0.8 × 0.5 × ½");
        assert!(!weights.contains_key(&us.public().to_peer_id()), "not ourselves");
        assert!(!weights.contains_key(&far), "a forged edge counts for nothing");

        // Answers from peers we don't trust are ignored; untrusting forgets what a peer told us.
        wot.learn(stranger_id, &[sign(&stranger, far, 100)]);
        assert!(!wot.weights().contains_key(&far));
        wot.set(friend_id, None);
        assert!(wot.weights().is_empty());
        friends.set(stranger_id, Some(0));
        assert_eq!(friends.trusted(), vec![us.public().to_peer_id()], "weight 0 removes");
        assert!(verify(&sign(&us, us.public().to_peer_id(), 50)).is_err(), "trusting itself");
    }
}
