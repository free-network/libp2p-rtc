//! The web of trust (plans/trust.md, layer 2): whom the node's user trusts to judge relays, and
//! whom those peers trust, so their opinions of relays can count (layer 3).
//!
//! A trust edge is a signed statement "I trust peer Y, this much". The user sets ours (rtc-node's
//! admin UI and `trust.json`; never an app). We learn the edges of the peers we trust by asking
//! them on [`EXCHANGE_PROTOCOL`]. A peer shows its edges only to a peer that proves it trusts it:
//! the request carries the asker's signed edge to the responder. So a user's graph is visible to
//! the people who chose to trust them, and the walk still reaches 2 hops.
//!
//! Flags (layer 3) are nodes' signed opinions of relays, spread on [`FLAGS_TOPIC`]. A node keeps
//! and counts only flags from peers in its trust set, weighted by their trust; the one exception
//! is a [`FlagKind::Contradiction`], which carries its proof and counts for everyone.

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

/// Where flags spread; every node forwards them, whoever it trusts.
pub(crate) const FLAGS_TOPIC: &str = "/libp2p-rtc/relay-flags/1";
const FLAG_DOMAIN: &str = "libp2p-rtc-relay-flag";
const FLAG_PAYLOAD_TYPE: &[u8] = b"/libp2p-rtc/relay-flag/1";
/// A flag holds this long; we publish ours again every [`FLAG_REPUBLISH`] while it stands.
const FLAG_LIFETIME: Duration = Duration::from_secs(7 * 24 * 60 * 60);
pub(crate) const FLAG_REPUBLISH: Duration = Duration::from_secs(30 * 60);
/// Most flaggers we keep per relay, and relays we keep flags for.
const MAX_FLAGGERS: usize = 64;
const MAX_FLAGGED: usize = 1024;

pub(crate) fn flags_topic() -> libp2p::gossipsub::IdentTopic {
    libp2p::gossipsub::IdentTopic::new(FLAGS_TOPIC)
}

/// What a flag says about a relay.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FlagKind {
    /// It treated the flagger badly enough to be flagged by its measurements.
    Scored,
    /// The flagger's user blocked it.
    Blocked,
    /// The flagger takes back its earlier flag.
    Cleared,
    /// It signed two announcements with the same timestamp and different limits: `proof` holds
    /// both. Counts for everyone, trusted or not.
    Contradiction,
}

/// "`flagger` thinks `relay` is bad (or no longer)", signed by `flagger`, with what it measured.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Flag {
    pub flagger: PeerId,
    pub relay: PeerId,
    pub kind: FlagKind,
    /// The flagger's local score for the relay, and the evidence behind it (plans/trust.md).
    pub score: f64,
    pub evidence: f64,
    pub issued: u64,
    pub expires: u64,
    /// For a contradiction: the two announcements.
    #[serde(default)]
    pub proof: Vec<serde_bytes::ByteBuf>,
}

impl Flag {
    /// It stands against the relay (not cleared).
    pub fn against(&self) -> bool {
        self.kind != FlagKind::Cleared
    }
}

pub(crate) fn sign_flag(key: &Keypair, relay: PeerId, kind: FlagKind, score: f64, evidence: f64, proof: Vec<Vec<u8>>) -> Vec<u8> {
    let issued = now();
    let flag = Flag {
        flagger: key.public().to_peer_id(),
        relay,
        kind,
        score,
        evidence,
        issued,
        expires: issued + FLAG_LIFETIME.as_secs(),
        proof: proof.into_iter().map(serde_bytes::ByteBuf::from).collect(),
    };
    let payload = serde_json::to_vec(&flag).expect("flags serialize");
    SignedEnvelope::new(key, FLAG_DOMAIN.into(), FLAG_PAYLOAD_TYPE.to_vec(), payload).expect("ed25519 keys sign").into_protobuf_encoding()
}

/// A valid flag: signed by its flagger, not expired, not from the future; a contradiction's proof
/// checks out.
pub(crate) fn verify_flag(bytes: &[u8]) -> Result<Flag, String> {
    let envelope = SignedEnvelope::from_protobuf_encoding(bytes).map_err(|e| e.to_string())?;
    let (payload, key) = envelope.payload_and_signing_key(FLAG_DOMAIN.into(), FLAG_PAYLOAD_TYPE).map_err(|e| e.to_string())?;
    let flag: Flag = serde_json::from_slice(payload).map_err(|e| e.to_string())?;
    let now = now();
    if key.to_peer_id() != flag.flagger || flag.flagger == flag.relay {
        return Err("not signed by its flagger, or flagging itself".into());
    }
    if flag.expires < now || flag.issued > now + SKEW.as_secs() {
        return Err("expired, or from the future".into());
    }
    if flag.kind == FlagKind::Contradiction && !contradicts(flag.relay, &flag.proof) {
        return Err("a contradiction without proof".into());
    }
    Ok(flag)
}

/// Two announcements signed by `relay`, with the same timestamp and different limits.
fn contradicts(relay: PeerId, proof: &[serde_bytes::ByteBuf]) -> bool {
    let [a, b] = proof else { return false };
    match (crate::announce::decode_any_age(a), crate::announce::decode_any_age(b)) {
        (Ok((ra, a)), Ok((rb, b))) => ra == relay && rb == relay && a.seq == b.seq && a.limits != b.limits,
        _ => false,
    }
}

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
    /// Whom our user trusts, and how much; 0 for peers it distrusts.
    pub trusted: BTreeMap<PeerId, u8>,
    /// How much each peer counts for us, 0 to 1: a direct edge its weight, a second hop
    /// [`SECOND_HOP`] of the product (only without a direct edge). Peers beyond 2 hops, and
    /// those we distrust, don't count.
    pub weights: BTreeMap<PeerId, f64>,
    /// Every edge we know: ours and those the peers we trust gave us.
    pub edges: Vec<TrustEdge>,
}

/// Channel bytes exchanged with a peer that make it worth suggesting (see [`suggestions`]).
const SUGGEST_BYTES: u64 = 64 * 1024;
/// Most suggestions offered at once.
const SUGGESTIONS: usize = 10;

/// A peer the user might want to trust, and why (see [`crate::Node::trust_suggestions`]). Only
/// ever a suggestion: nothing trusts it until the user does.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct TrustSuggestion {
    pub peer: PeerId,
    /// Peers we trust who trust it, and how much it counts for us through them already.
    pub trusted_by: Vec<PeerId>,
    pub weight: f64,
    /// Bytes our apps exchanged with it on channels since the node started.
    pub bytes: u64,
    /// Unix seconds we last saw it, if the peer book remembers it.
    pub last_seen: Option<u64>,
}

/// Peers worth suggesting to trust: those peers we trust trust (the second hop), and those our
/// apps exchanged at least [`SUGGEST_BYTES`] with (relays don't count for traffic: carrying
/// bytes isn't knowing someone). Never ourselves, nor anyone the user already trusts or
/// distrusts. Most trusters first, then most bytes; at most [`SUGGESTIONS`].
pub(crate) fn suggestions(
    graph: &TrustGraph,
    us: PeerId,
    traffic: &HashMap<PeerId, u64>,
    last_seen: &HashMap<PeerId, u64>,
    relays: &std::collections::HashSet<PeerId>,
) -> Vec<TrustSuggestion> {
    let mut trusted_by: BTreeMap<PeerId, Vec<PeerId>> = BTreeMap::new();
    for edge in graph.edges.iter().filter(|e| e.truster != us && graph.trusted.get(&e.truster).is_some_and(|w| *w > 0)) {
        trusted_by.entry(edge.trusted).or_default().push(edge.truster);
    }
    let talked = traffic.iter().filter(|(p, bytes)| **bytes >= SUGGEST_BYTES && !relays.contains(p)).map(|(p, _)| *p);
    let mut out: Vec<TrustSuggestion> = trusted_by
        .keys()
        .copied()
        .chain(talked)
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .filter(|p| *p != us && !graph.trusted.contains_key(p))
        .map(|peer| TrustSuggestion {
            peer,
            trusted_by: trusted_by.get(&peer).cloned().unwrap_or_default(),
            weight: graph.weights.get(&peer).copied().unwrap_or(0.0),
            bytes: traffic.get(&peer).copied().unwrap_or(0),
            last_seen: last_seen.get(&peer).copied(),
        })
        .collect();
    out.sort_by_key(|s| (std::cmp::Reverse(s.trusted_by.len()), std::cmp::Reverse(s.bytes)));
    out.truncate(SUGGESTIONS);
    out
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
    /// Flags we keep: from peers we trust, and contradictions; by relay, then flagger.
    flags: HashMap<PeerId, HashMap<PeerId, Flag>>,
    /// Our own flags, signed, and when we last published each.
    own_flags: HashMap<PeerId, (FlagKind, Vec<u8>, u64)>,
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

    /// Trusts `peer` with `weight` (1 to [`MAX_WEIGHT`]); with 0, distrusts it: it counts for
    /// nothing, whoever else trusts it. `None` forgets it. Distrust stays local: it isn't signed or
    /// shown to anyone, which would publish a negative opinion.
    pub(crate) fn set(&mut self, peer: PeerId, weight: Option<u8>) {
        let Some(key) = &self.key else { return };
        self.signed.remove(&peer);
        self.learned.remove(&peer);
        match weight.filter(|w| *w <= MAX_WEIGHT) {
            Some(weight) if Some(peer) != self.us() => {
                if weight > 0 {
                    self.signed.insert(peer, sign(key, peer, weight));
                }
                self.trusted.insert(peer, weight);
            }
            _ => {
                self.trusted.remove(&peer);
            }
        }
    }

    /// The peers we trust (not those we distrust): whose edges we fetch.
    pub(crate) fn trusted(&self) -> Vec<PeerId> {
        self.trusted.iter().filter(|(_, w)| **w > 0).map(|(p, _)| *p).collect()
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

    /// How much each peer within 2 hops counts for us, above 0 and up to 1. Our user's own edge
    /// to a peer is its weight, whatever the peers we trust say of it (as in Freenet's web of
    /// trust); a second hop counts only for peers without one, the best path winning.
    pub(crate) fn weights(&self) -> BTreeMap<PeerId, f64> {
        let us = self.us();
        let mut weights: BTreeMap<PeerId, f64> = BTreeMap::new();
        for (peer, weight) in self.trusted.iter().filter(|(_, w)| **w > 0) {
            let direct = f64::from(*weight) / f64::from(MAX_WEIGHT);
            for edge in self.learned.get(peer).into_iter().flatten() {
                if Some(edge.trusted) == us || self.trusted.contains_key(&edge.trusted) {
                    continue;
                }
                let second = direct * f64::from(edge.weight) / f64::from(MAX_WEIGHT) * SECOND_HOP;
                let entry = weights.entry(edge.trusted).or_default();
                *entry = entry.max(second);
            }
            weights.insert(*peer, direct);
        }
        weights
    }

    /// A flag heard on the topic: kept if its flagger is in our trust set (or it's a
    /// contradiction), replacing that flagger's older flag for the relay.
    pub(crate) fn hear_flag(&mut self, bytes: &[u8]) {
        let Ok(flag) = verify_flag(bytes) else { return };
        if Some(flag.flagger) == self.us() {
            return;
        }
        if flag.kind != FlagKind::Contradiction && !self.weights().contains_key(&flag.flagger) {
            return;
        }
        if !self.flags.contains_key(&flag.relay) && self.flags.len() >= MAX_FLAGGED {
            return;
        }
        let flaggers = self.flags.entry(flag.relay).or_default();
        if flaggers.get(&flag.flagger).is_some_and(|known| known.issued >= flag.issued) {
            return; // a replay, or older
        }
        if flaggers.contains_key(&flag.flagger) || flaggers.len() < MAX_FLAGGERS {
            flaggers.insert(flag.flagger, flag);
        }
    }

    /// The flags standing against `relay` that count for us, with each flagger's weight:
    /// contradictions count 1 whoever signed them.
    pub(crate) fn flags_against(&self, relay: &PeerId) -> Vec<(Flag, f64)> {
        let (weights, now) = (self.weights(), now());
        let Some(flaggers) = self.flags.get(relay) else { return Vec::new() };
        flaggers
            .values()
            .filter(|f| f.against() && f.expires >= now)
            .filter_map(|f| match f.kind {
                FlagKind::Contradiction => Some((f.clone(), 1.0)),
                _ => weights.get(&f.flagger).map(|w| (f.clone(), *w)),
            })
            .collect()
    }

    /// Our flag for `relay` should be `kind` (`None`: no flag, clearing one we published). The
    /// signed flag to publish, if that's news or it's time to publish it again.
    pub(crate) fn own_flag(&mut self, relay: PeerId, kind: Option<FlagKind>, score: f64, evidence: f64, proof: Vec<Vec<u8>>) -> Option<Vec<u8>> {
        let key = self.key.as_ref()?;
        let now = now();
        // A proven contradiction stands: published again as signed, proof and all.
        if let Some((FlagKind::Contradiction, signed, at)) = self.own_flags.get(&relay) {
            if now < at + FLAG_REPUBLISH.as_secs() {
                return None;
            }
            let signed = signed.clone();
            self.own_flags.insert(relay, (FlagKind::Contradiction, signed.clone(), now));
            return Some(signed);
        }
        match (kind, self.own_flags.get(&relay)) {
            (None, None) => None,
            (None, Some((FlagKind::Cleared, _, _))) => None,
            (Some(kind), Some((known, _, at))) if *known == kind && now < at + FLAG_REPUBLISH.as_secs() => None,
            (Some(kind), Some((known, signed, _))) if *known == kind => {
                let signed = signed.clone();
                self.own_flags.insert(relay, (kind, signed.clone(), now));
                Some(signed)
            }
            (kind, _) => {
                let kind = kind.unwrap_or(FlagKind::Cleared);
                let signed = sign_flag(key, relay, kind, score, evidence, proof);
                self.own_flags.insert(relay, (kind, signed.clone(), now));
                Some(signed)
            }
        }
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
        friends.set(stranger_id, None);
        assert_eq!(friends.trusted(), vec![us.public().to_peer_id()], "None forgets");
        assert!(verify(&sign(&us, us.public().to_peer_id(), 50)).is_err(), "trusting itself");
    }

    #[test]
    fn our_own_edge_beats_a_friends_and_distrust_stays_local() {
        let (us, friend) = (Keypair::generate_ed25519(), Keypair::generate_ed25519());
        let friend_id = friend.public().to_peer_id();
        let (low, distrusted) = (PeerId::random(), PeerId::random());
        let mut wot = Wot::new(us.clone(), BTreeMap::from([(friend_id, 100), (low, 10), (distrusted, 0)]));
        let friends = Wot::new(friend, BTreeMap::from([(low, 100), (distrusted, 100), (us.public().to_peer_id(), 100)]));
        wot.learn(friend_id, &friends.answer(us.public().to_peer_id(), &wot.edge_to(&friend_id).unwrap()));

        let weights = wot.weights();
        assert!((weights[&low] - 0.1).abs() < 1e-9, "our 10, not the friend's 100 × ½");
        assert!(!weights.contains_key(&distrusted), "distrusted: counts for nothing");
        assert!(wot.edge_to(&distrusted).is_none(), "distrust isn't signed");
        assert!(!wot.trusted().contains(&distrusted), "nor fetched from");
        assert_eq!(wot.graph().trusted[&distrusted], 0, "but shown to our user");
        let relay = PeerId::random();
        let distrusted_key = Keypair::generate_ed25519();
        wot.set(distrusted_key.public().to_peer_id(), Some(0));
        wot.hear_flag(&sign_flag(&distrusted_key, relay, FlagKind::Blocked, 0.0, 0.0, vec![]));
        assert!(wot.flags_against(&relay).is_empty(), "a distrusted peer's flags don't count");
    }

    #[test]
    fn suggests_second_hops_and_peers_we_talk_to_never_the_trusted_or_relays() {
        let (us, friend, other) = (Keypair::generate_ed25519(), Keypair::generate_ed25519(), Keypair::generate_ed25519());
        let (us_id, friend_id, other_id) = (us.public().to_peer_id(), friend.public().to_peer_id(), other.public().to_peer_id());
        let (far, contact, relay, chatty_distrusted, quiet) = (PeerId::random(), PeerId::random(), PeerId::random(), PeerId::random(), PeerId::random());
        let mut wot = Wot::new(us.clone(), BTreeMap::from([(friend_id, 100), (other_id, 60), (chatty_distrusted, 0)]));
        for (key, id) in [(&friend, friend_id), (&other, other_id)] {
            let theirs = Wot::new(key.clone(), BTreeMap::from([(far, 80), (us_id, 100)]));
            wot.learn(id, &theirs.answer(us_id, &wot.edge_to(&id).unwrap()));
        }
        let traffic = HashMap::from([(contact, 1 << 20), (relay, 1 << 30), (chatty_distrusted, 1 << 20), (quiet, 100), (friend_id, 1 << 20)]);
        let relays = std::collections::HashSet::from([relay]);
        let got = suggestions(&wot.graph(), us_id, &traffic, &HashMap::from([(contact, 42)]), &relays);
        let peers: Vec<PeerId> = got.iter().map(|s| s.peer).collect();
        assert_eq!(peers, vec![far, contact], "two trusters first; not the relay, the distrusted, the quiet one, or a friend");
        assert_eq!(got[0].trusted_by.len(), 2);
        assert!(got[0].weight > 0.0 && got[0].bytes == 0);
        assert_eq!((got[1].bytes, got[1].last_seen), (1 << 20, Some(42)));
    }

    #[test]
    fn flags_count_only_from_trusted_peers_and_clear() {
        let (us, friend, stranger) = (Keypair::generate_ed25519(), Keypair::generate_ed25519(), Keypair::generate_ed25519());
        let (friend_id, relay) = (friend.public().to_peer_id(), PeerId::random());
        let mut wot = Wot::new(us, BTreeMap::from([(friend_id, 60)]));
        wot.hear_flag(&sign_flag(&stranger, relay, FlagKind::Scored, 0.1, 30.0, vec![]));
        assert!(wot.flags_against(&relay).is_empty(), "a stranger's flag counts for nothing");
        wot.hear_flag(&sign_flag(&friend, relay, FlagKind::Blocked, 0.5, 0.0, vec![]));
        let against = wot.flags_against(&relay);
        assert_eq!(against.len(), 1);
        assert!((against[0].1 - 0.6).abs() < 1e-9);
        // A contradiction without proof is refused.
        assert!(verify_flag(&sign_flag(&stranger, relay, FlagKind::Contradiction, 0.5, 0.0, vec![])).is_err());
        // Clearing takes it back (a newer flag replaces the older one).
        std::thread::sleep(Duration::from_millis(1100));
        wot.hear_flag(&sign_flag(&friend, relay, FlagKind::Cleared, 0.9, 25.0, vec![]));
        assert!(wot.flags_against(&relay).is_empty());

        // Our own flags: published when news, not again until it's time; clearing once.
        let mut ours = Wot::new(Keypair::generate_ed25519(), BTreeMap::new());
        assert!(ours.own_flag(relay, None, 0.5, 0.0, vec![]).is_none(), "nothing to clear");
        assert!(ours.own_flag(relay, Some(FlagKind::Scored), 0.1, 30.0, vec![]).is_some());
        assert!(ours.own_flag(relay, Some(FlagKind::Scored), 0.1, 30.0, vec![]).is_none(), "not news");
        assert!(ours.own_flag(relay, None, 0.6, 30.0, vec![]).is_some(), "cleared");
        assert!(ours.own_flag(relay, None, 0.6, 30.0, vec![]).is_none());
    }

    #[test]
    fn a_contradiction_needs_two_announcements_with_one_timestamp_and_different_limits() {
        let (relay_key, flagger) = (Keypair::generate_ed25519(), Keypair::generate_ed25519());
        let relay = relay_key.public().to_peer_id();
        let addrs = vec!["/ip4/203.0.113.7/tcp/4001".parse().unwrap()];
        let (small, big) = (crate::RelayLimits { max_circuits: 1, ..Default::default() }, crate::RelayLimits::default());
        // Signed within the same second, most likely; try until they are.
        let (a, b) = loop {
            let a = crate::announce::encode(&relay_key, addrs.clone(), &small, crate::announce::Load::None, None).unwrap();
            let b = crate::announce::encode(&relay_key, addrs.clone(), &big, crate::announce::Load::None, None).unwrap();
            let seq = |x: &[u8]| crate::announce::decode_any_age(x).unwrap().1.seq;
            if seq(&a) == seq(&b) {
                break (a, b);
            }
        };
        let same = crate::announce::encode(&relay_key, addrs.clone(), &small, crate::announce::Load::None, None).unwrap();
        assert!(verify_flag(&sign_flag(&flagger, relay, FlagKind::Contradiction, 0.0, 0.0, vec![a.clone(), b.clone()])).is_ok());
        assert!(verify_flag(&sign_flag(&flagger, relay, FlagKind::Contradiction, 0.0, 0.0, vec![a.clone(), same])).is_err(), "same limits");
        assert!(verify_flag(&sign_flag(&flagger, PeerId::random(), FlagKind::Contradiction, 0.0, 0.0, vec![a, b])).is_err(), "another relay's");
    }
}
