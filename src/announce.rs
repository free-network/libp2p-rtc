//! Relay discovery: relays periodically flood a signed record of their addresses on a gossipsub
//! topic every node subscribes to, so peers learn relays (and their limits and credit terms) from
//! whoever they're connected to.

use std::time::Duration;

use crate::rt::{SystemTime, UNIX_EPOCH};

use libp2p::core::signed_envelope::SignedEnvelope;
use libp2p::gossipsub;
use libp2p::identity::Keypair;
use libp2p::multiaddr::Protocol;
use libp2p::{Multiaddr, PeerId};

use crate::RelayLimits;

pub(crate) const TOPIC: &str = "/libp2p-rtc/relays/1";
/// How often a relay announces itself.
pub(crate) const INTERVAL: Duration = Duration::from_secs(60);
/// A relay also announces when a peer subscribes, so newcomers needn't wait for the next round,
/// but at most this often: every announcement floods the whole network.
pub(crate) const MIN_GAP: Duration = Duration::from_secs(10);
/// Announcements older than this (by their signed timestamp) are dropped, so replaying an old
/// record can't keep a dead relay listed.
pub(crate) const TTL: Duration = Duration::from_secs(5 * 60);
/// Tolerated clock skew for records from the future.
const SKEW: Duration = Duration::from_secs(60);

/// Asks a peer for the relay announcements it has heard (still fresh) and its own: request `()`,
/// answer the signed announcements, checked like those on the topic. A node that can't hold
/// enough reservations asks, instead of waiting up to [`INTERVAL`] to hear relays it doesn't know.
pub(crate) const EXCHANGE_PROTOCOL: libp2p::StreamProtocol = libp2p::StreamProtocol::new("/libp2p-rtc/relay-exchange/1");
/// Most announcements one answer carries.
pub(crate) const EXCHANGE_MAX: usize = 32;
/// How often we ask the same peer.
pub(crate) const EXCHANGE_AGAIN: Duration = Duration::from_secs(10 * 60);

pub(crate) fn topic() -> gossipsub::IdentTopic {
    gossipsub::IdentTopic::new(TOPIC)
}

const DOMAIN: &str = "libp2p-rtc-relay-announcement";
const PAYLOAD_TYPE: &[u8] = b"/libp2p-rtc/relay-announcement/1";

const FAMILY_DOMAIN: &[u8] = b"libp2p-rtc-family";

/// What a relay announces: where to reach it and what it offers. Signed by the relay's key.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Announcement {
    /// When it was made (unix seconds); stale ones are dropped.
    pub seq: u64,
    /// Dialable addresses, each ending in `/p2p/<relay>`.
    pub addrs: Vec<Multiaddr>,
    pub limits: RelayLimits,
    /// How full it is: relays say so before they start refusing.
    #[serde(default)]
    pub load: Load,
    /// The operator's family, if it declares one: relays of one family aren't used together.
    /// Checked on decoding; one that doesn't check out is dropped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub family: Option<Family>,
    /// The signed envelope it came in, to pass on (relay exchange).
    #[serde(skip)]
    pub signed: Vec<u8>,
}

/// How full a relay is (plans/relay-selection.md, §3, after I2P's congestion caps): past 80% of
/// any of its limits `Moderate`, past 90% `Severe`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Load {
    #[default]
    None,
    Moderate,
    Severe,
}

impl Load {
    /// The level after this one at `fill` (0 to 1): up past 80% and 90%, down only below 70% and
    /// 80%, so it doesn't flap (each change floods an announcement).
    pub(crate) fn next(self, fill: f64) -> Load {
        match self {
            _ if fill > 0.9 => Load::Severe,
            Load::Severe if fill > 0.8 => Load::Severe,
            _ if fill > 0.8 => Load::Moderate,
            Load::Severe | Load::Moderate if fill > 0.7 => Load::Moderate,
            _ => Load::None,
        }
    }
}

/// A relay's operator family: a key the operator's relays share (protobuf-encoded public key),
/// and its signature over `libp2p-rtc-family` ‖ the relay's peer id bytes, so nobody can claim
/// another operator's family to make nodes avoid its relays.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Family {
    pub key: serde_bytes::ByteBuf,
    pub sig: serde_bytes::ByteBuf,
}

impl Family {
    fn sign(family: &Keypair, relay: PeerId) -> Family {
        let msg = [FAMILY_DOMAIN, &relay.to_bytes()].concat();
        Family {
            key: family.public().encode_protobuf().into(),
            sig: family.sign(&msg).expect("ed25519 keys sign").into(),
        }
    }

    /// The family's id (its key's peer id), if the signature for `relay` checks out.
    pub(crate) fn verify(&self, relay: PeerId) -> Option<PeerId> {
        let key = libp2p::identity::PublicKey::try_decode_protobuf(&self.key).ok()?;
        let msg = [FAMILY_DOMAIN, &relay.to_bytes()].concat();
        key.verify(&msg, &self.sig).then(|| key.to_peer_id())
    }
}

pub(crate) fn encode(key: &Keypair, addrs: Vec<Multiaddr>, limits: &RelayLimits, load: Load, family: Option<&Keypair>) -> Option<Vec<u8>> {
    let id = key.public().to_peer_id();
    let addrs: Vec<Multiaddr> = addrs.into_iter().filter_map(|a| dialable(a, id)).collect();
    if addrs.is_empty() {
        return None;
    }
    let family = family.map(|f| Family::sign(f, id));
    let announcement = Announcement { seq: now(), addrs, limits: limits.clone(), load, family, signed: Vec::new() };
    let payload = serde_json::to_vec(&announcement).expect("announcement serializes");
    match SignedEnvelope::new(key, DOMAIN.into(), PAYLOAD_TYPE.to_vec(), payload) {
        Ok(envelope) => Some(envelope.into_protobuf_encoding()),
        Err(e) => {
            tracing::warn!(%e, "signing relay announcement failed");
            None
        }
    }
}

/// A verified announcement and the relay that signed it, however old (contradiction proofs).
pub(crate) fn decode_any_age(bytes: &[u8]) -> Result<(PeerId, Announcement), String> {
    let envelope = SignedEnvelope::from_protobuf_encoding(bytes).map_err(|e| e.to_string())?;
    let (payload, key) = envelope.payload_and_signing_key(DOMAIN.into(), PAYLOAD_TYPE).map_err(|e| e.to_string())?;
    let announcement: Announcement = serde_json::from_slice(payload).map_err(|e| e.to_string())?;
    Ok((key.to_peer_id(), announcement))
}

/// A verified, fresh announcement and the relay that signed it.
pub(crate) fn decode(bytes: &[u8]) -> Result<(PeerId, Announcement), String> {
    let envelope = SignedEnvelope::from_protobuf_encoding(bytes).map_err(|e| e.to_string())?;
    let (payload, key) = envelope.payload_and_signing_key(DOMAIN.into(), PAYLOAD_TYPE).map_err(|e| e.to_string())?;
    let relay = key.to_peer_id();
    let mut announcement: Announcement = serde_json::from_slice(payload).map_err(|e| e.to_string())?;
    if !fresh(announcement.seq) {
        return Err(format!("stale or future announcement (seq {})", announcement.seq));
    }
    announcement.addrs.retain(|a| dialable(a.clone(), relay).as_ref() == Some(a));
    if announcement.addrs.is_empty() {
        return Err("no dialable addresses".into());
    }
    if announcement.family.as_ref().is_some_and(|f| f.verify(relay).is_none()) {
        tracing::debug!(%relay, "dropping a family that doesn't check out");
        announcement.family = None;
    }
    announcement.signed = bytes.to_vec();
    Ok((relay, announcement))
}

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).expect("clock after 1970").as_secs()
}

pub(crate) fn fresh(seq: u64) -> bool {
    let now = now();
    seq + TTL.as_secs() >= now && seq <= now + SKEW.as_secs()
}

/// `addr` ending in `/p2p/<id>`, or `None` if it's a circuit or names another peer.
fn dialable(addr: Multiaddr, id: PeerId) -> Option<Multiaddr> {
    if addr.iter().any(|p| p == Protocol::P2pCircuit) {
        return None;
    }
    match addr.iter().last() {
        Some(Protocol::P2p(p)) if p == id => Some(addr),
        Some(Protocol::P2p(_)) => None,
        _ => Some(addr.with(Protocol::P2p(id))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn announcements_round_trip_and_reject_tampering() {
        let key = Keypair::generate_ed25519();
        let id = key.public().to_peer_id();
        let other = Keypair::generate_ed25519().public().to_peer_id();
        let addrs = vec![
            "/ip4/203.0.113.7/udp/4001/quic-v1".parse().unwrap(),
            format!("/ip4/203.0.113.7/tcp/4001/p2p/{id}").parse().unwrap(),
            format!("/ip4/203.0.113.7/tcp/4001/p2p/{other}").parse().unwrap(), // not ours: dropped
            format!("/ip4/203.0.113.8/tcp/4001/p2p/{other}/p2p-circuit").parse().unwrap(), // circuit: dropped
        ];
        let limits = RelayLimits { max_circuits: 1024, onion: Some(crate::OnionRelayLimits::default()), ..RelayLimits::default() };
        let bytes = encode(&key, addrs, &limits, Load::Moderate, None).unwrap();
        let (relay, got) = decode(&bytes).unwrap();
        assert_eq!(relay, id);
        assert_eq!(got.limits, limits);
        assert_eq!((got.load, got.family), (Load::Moderate, None));
        let want: Vec<Multiaddr> = vec![
            format!("/ip4/203.0.113.7/udp/4001/quic-v1/p2p/{id}").parse().unwrap(),
            format!("/ip4/203.0.113.7/tcp/4001/p2p/{id}").parse().unwrap(),
        ];
        assert_eq!(got.addrs, want);

        let mut tampered = bytes.clone();
        let i = tampered.len() - 40; // inside the payload or signature
        tampered[i] ^= 1;
        assert!(decode(&tampered).is_err());

        assert!(encode(&key, vec![], &limits, Load::None, None).is_none());
        let now = now();
        assert!(fresh(now) && !fresh(now - TTL.as_secs() - 1) && !fresh(now + SKEW.as_secs() + 1));
    }

    #[test]
    fn families_check_out_only_for_the_relay_they_were_signed_for() {
        let (key, family) = (Keypair::generate_ed25519(), Keypair::generate_ed25519());
        let addrs = vec!["/ip4/203.0.113.7/tcp/4001".parse().unwrap()];
        let bytes = encode(&key, addrs, &RelayLimits::default(), Load::None, Some(&family)).unwrap();
        let (relay, got) = decode(&bytes).unwrap();
        assert_eq!(got.family.unwrap().verify(relay), Some(family.public().to_peer_id()));
        // Copied into another relay's announcement, it doesn't.
        let stolen = Family::sign(&family, relay);
        assert_eq!(stolen.verify(Keypair::generate_ed25519().public().to_peer_id()), None);
    }

    #[test]
    fn load_rises_past_80_and_90_percent_and_falls_10_below() {
        assert_eq!(Load::None.next(0.85), Load::Moderate);
        assert_eq!(Load::None.next(0.95), Load::Severe);
        assert_eq!(Load::Severe.next(0.85), Load::Severe, "no flapping");
        assert_eq!(Load::Severe.next(0.75), Load::Moderate);
        assert_eq!(Load::Moderate.next(0.75), Load::Moderate);
        assert_eq!(Load::Moderate.next(0.65), Load::None);
        assert_eq!(Load::None.next(0.75), Load::None);
    }
}
