//! Peer discovery. Every node signs a *peer record* (its addresses and a timestamp) and
//! - floods it on the peers topic, so connected nodes cache it;
//! - stores it in a Kademlia DHT under its peer id, so any node can resolve it;
//! - hands it to its apps as a *hint* (`rtc1.<base64url>`), which they publish wherever their
//!   peers look and pass to `open`.
//!
//! Records are signed by the peer they describe, so nobody can forge or overwrite another's.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use data_encoding::BASE64URL_NOPAD;
use libp2p::core::signed_envelope::SignedEnvelope;
use libp2p::identity::Keypair;
use libp2p::multiaddr::Protocol;
use libp2p::{floodsub, kad, Multiaddr, PeerId, StreamProtocol};

use crate::{Error, Result};

pub(crate) const TOPIC: &str = "/libp2p-rtc/peers/1";
/// A DHT of our own: IPFS's would mix in nodes that don't speak our record format.
pub(crate) const KAD_PROTOCOL: StreamProtocol = StreamProtocol::new("/libp2p-rtc/kad/1");
/// We republish this often, and at once when our addresses change.
pub(crate) const REPUBLISH: Duration = Duration::from_secs(20 * 60);
/// Records older than this are dropped from the cache and the DHT.
pub(crate) const RECORD_TTL: Duration = Duration::from_secs(2 * 60 * 60);
/// How often the event loop checks whether our addresses changed.
pub(crate) const CHECK: Duration = Duration::from_secs(15);
/// At most this often when a newcomer subscribes: every record floods the whole network.
pub(crate) const MIN_GAP: Duration = Duration::from_secs(10);

const DOMAIN: &str = "libp2p-rtc-peer-record";
const PAYLOAD_TYPE: &[u8] = b"/libp2p-rtc/peer-record/1";
const HINT_PREFIX: &str = "rtc1.";
const KEY_PREFIX: &[u8] = b"/libp2p-rtc/peer/";

pub(crate) fn topic() -> floodsub::Topic {
    floodsub::Topic::new(TOPIC)
}

/// Where a peer can be dialled, as it said itself.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct PeerRecord {
    /// When it was signed, in unix milliseconds: newer records replace older ones.
    pub seq: u64,
    /// Each ending in `/p2p/<peer>`; relay circuits and onion addresses included.
    pub addrs: Vec<Multiaddr>,
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

impl PeerRecord {
    /// Within the TTL (and not from the future, beyond some clock skew).
    pub fn fresh(&self) -> bool {
        let now = now_ms();
        self.seq + RECORD_TTL.as_millis() as u64 >= now && self.seq <= now + 60_000
    }
}

/// Signs our record: the envelope bytes floodsub, the DHT and hints all carry.
pub(crate) fn sign(key: &Keypair, addrs: &[Multiaddr]) -> Vec<u8> {
    let id = key.public().to_peer_id();
    let addrs = addrs.iter().filter_map(|a| with_id(a.clone(), id)).collect();
    let record = PeerRecord { seq: now_ms(), addrs };
    let payload = serde_json::to_vec(&record).expect("peer record serializes");
    SignedEnvelope::new(key, DOMAIN.into(), PAYLOAD_TYPE.to_vec(), payload)
        .expect("ed25519/secp256k1/ecdsa keys can sign")
        .into_protobuf_encoding()
}

/// The peer that signed `bytes`, and its record with only addresses that name it.
pub(crate) fn verify(bytes: &[u8]) -> std::result::Result<(PeerId, PeerRecord), String> {
    let envelope = SignedEnvelope::from_protobuf_encoding(bytes).map_err(|e| e.to_string())?;
    let (payload, key) = envelope.payload_and_signing_key(DOMAIN.into(), PAYLOAD_TYPE).map_err(|e| e.to_string())?;
    let peer = key.to_peer_id();
    let mut record: PeerRecord = serde_json::from_slice(payload).map_err(|e| e.to_string())?;
    record.addrs.retain(|a| with_id(a.clone(), peer).as_ref() == Some(a));
    Ok((peer, record))
}

/// `addr` ending in `/p2p/<id>`, or `None` if it names another peer.
fn with_id(addr: Multiaddr, id: PeerId) -> Option<Multiaddr> {
    match addr.iter().last() {
        Some(Protocol::P2p(p)) if p == id => Some(addr),
        Some(Protocol::P2p(_)) => None,
        _ => Some(addr.with(Protocol::P2p(id))),
    }
}

pub(crate) fn kad_key(peer: &PeerId) -> kad::RecordKey {
    kad::RecordKey::new(&[KEY_PREFIX, &peer.to_bytes()].concat())
}

/// A DHT record is acceptable if it's signed by the peer its key names and newer than `stored`.
pub(crate) fn acceptable(record: &kad::Record, stored: Option<&kad::Record>) -> bool {
    let Ok((peer, new)) = verify(&record.value) else { return false };
    if record.key != kad_key(&peer) || !new.fresh() {
        return false;
    }
    let older = stored.and_then(|s| verify(&s.value).ok()).map(|(_, old)| old.seq);
    older.is_none_or(|seq| new.seq > seq)
}

pub(crate) fn encode_hint(signed: &[u8]) -> String {
    format!("{HINT_PREFIX}{}", BASE64URL_NOPAD.encode(signed))
}

/// The peer a hint is for and its addresses. Hints aren't checked for age: apps may keep them
/// for a long time, and a stale address just fails to connect.
pub fn decode_hint(hint: &str) -> Result<(PeerId, Vec<Multiaddr>)> {
    let bad = |why: String| Error::BadHint(why);
    let encoded = hint.strip_prefix(HINT_PREFIX).ok_or_else(|| bad("unknown hint version".into()))?;
    let bytes = BASE64URL_NOPAD.decode(encoded.as_bytes()).map_err(|e| bad(e.to_string()))?;
    let (peer, record) = verify(&bytes).map_err(bad)?;
    Ok((peer, record.addrs))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hints_and_records_are_signed_by_their_peer() {
        let key = Keypair::generate_ed25519();
        let peer = key.public().to_peer_id();
        let other = PeerId::random();
        let addrs: Vec<Multiaddr> = vec![
            "/ip4/1.2.3.4/udp/1/quic-v1".parse().unwrap(),
            format!("/ip4/5.6.7.8/tcp/1/p2p/{other}/p2p-circuit/p2p/{peer}").parse().unwrap(),
            format!("/ip4/9.9.9.9/tcp/1/p2p/{other}").parse().unwrap(), // someone else's: dropped
        ];
        let signed = sign(&key, &addrs);
        let (p, got) = decode_hint(&encode_hint(&signed)).unwrap();
        assert_eq!(p, peer);
        assert_eq!(got.len(), 2);
        assert!(got.iter().all(|a| a.iter().last() == Some(Protocol::P2p(peer))));
        assert!(matches!(decode_hint("rtc9.xyz"), Err(Error::BadHint(_))));

        // DHT records: right key, newer than what's stored, signed by that peer.
        let record = kad::Record::new(kad_key(&peer), signed.clone());
        assert!(acceptable(&record, None));
        assert!(!acceptable(&kad::Record::new(kad_key(&other), signed.clone()), None), "under another peer's key");
        std::thread::sleep(Duration::from_millis(2));
        let newer = kad::Record::new(kad_key(&peer), sign(&key, &addrs));
        assert!(acceptable(&newer, Some(&record)));
        assert!(!acceptable(&record, Some(&newer)), "older than stored");
        let mut tampered = signed;
        let last = tampered.len() - 1;
        tampered[last] ^= 1;
        assert!(!acceptable(&kad::Record::new(kad_key(&peer), tampered), None));
    }
}
