//! Peer discovery. Every node signs a *peer record* (its addresses and a timestamp) and
//! - floods it on the peers topic, so connected nodes cache it;
//! - stores it in a Kademlia DHT under its peer id, so any node can resolve it;
//! - hands it to its apps as a *hint* (`rtc1.<base64url>`), which they publish wherever their
//!   peers look and pass to `open`.
//!
//! Records are signed by the peer they describe, so nobody can forge or overwrite another's.

use std::time::Duration;

use crate::rt::{SystemTime, UNIX_EPOCH};

use data_encoding::BASE64URL_NOPAD;
use libp2p::core::signed_envelope::SignedEnvelope;
use libp2p::identity::Keypair;
use libp2p::multiaddr::Protocol;
use libp2p::{gossipsub, kad, Multiaddr, PeerId, StreamProtocol};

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

pub(crate) fn topic() -> gossipsub::IdentTopic {
    gossipsub::IdentTopic::new(TOPIC)
}

/// Where a peer can be dialled, as it said itself.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct PeerRecord {
    /// When it was signed, in unix milliseconds: newer records replace older ones.
    pub seq: u64,
    /// Each ending in `/p2p/<peer>`; relay circuits and onion addresses included.
    pub addrs: Vec<Multiaddr>,
    /// The signed envelope it came in, to pass on (peer exchange).
    #[serde(skip)]
    pub signed: Vec<u8>,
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

/// Signs our record: the envelope bytes floodsub and the DHT carry.
pub(crate) fn sign(key: &Keypair, addrs: &[Multiaddr]) -> Vec<u8> {
    let id = key.public().to_peer_id();
    seal(key, addrs.iter().filter_map(|a| with_id(a.clone(), id)).collect())
}

/// Signs a hint: [`hint_addrs`], each without the trailing `/p2p/<our id>` (the signature names
/// us), so it stays short enough to paste. [`verify`] puts the id back.
pub(crate) fn sign_hint(key: &Keypair, addrs: &[Multiaddr]) -> Vec<u8> {
    let id = key.public().to_peer_id();
    let strip = |a: &Multiaddr| {
        let mut a = with_id(a.clone(), id)?;
        a.pop();
        Some(a)
    };
    seal(key, addrs.iter().filter_map(strip).collect())
}

fn seal(key: &Keypair, addrs: Vec<Multiaddr>) -> Vec<u8> {
    let record = PeerRecord { seq: now_ms(), addrs, signed: Vec::new() };
    let payload = serde_json::to_vec(&record).expect("peer record serializes");
    SignedEnvelope::new(key, DOMAIN.into(), PAYLOAD_TYPE.to_vec(), payload)
        .expect("ed25519/secp256k1/ecdsa keys can sign")
        .into_protobuf_encoding()
}

/// The peer that signed `bytes`, and its record without addresses naming another peer, each
/// ending in `/p2p/<peer>`.
pub(crate) fn verify(bytes: &[u8]) -> std::result::Result<(PeerId, PeerRecord), String> {
    let envelope = SignedEnvelope::from_protobuf_encoding(bytes).map_err(|e| e.to_string())?;
    let (payload, key) = envelope.payload_and_signing_key(DOMAIN.into(), PAYLOAD_TYPE).map_err(|e| e.to_string())?;
    let peer = key.to_peer_id();
    let mut record: PeerRecord = serde_json::from_slice(payload).map_err(|e| e.to_string())?;
    record.addrs = record.addrs.into_iter().filter_map(|a| with_id(a, peer)).collect();
    record.signed = bytes.to_vec();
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

/// A record names at most this many addresses. Hosts can have well over a hundred (IPv6 temporary
/// addresses, QUIC and TCP each): Kademlia drops messages over 16 KiB, and dialling them all takes
/// minutes.
pub(crate) const MAX_RECORD_ADDRS: usize = 32;

/// A DHT server keeps at most this many addresses per peer in its routing table.
pub(crate) const DHT_PEER_ADDRS: usize = 8;

/// Dial preference: relay circuits (they work from anywhere; DCUtR upgrades them), then public,
/// private, and loopback or link-local addresses.
pub(crate) fn rank(addr: &Multiaddr) -> u8 {
    use std::net::IpAddr;
    if addr.iter().any(|p| p == Protocol::P2pCircuit) {
        return 0;
    }
    let ip = addr.iter().find_map(|p| match p {
        Protocol::Ip4(ip) => Some(IpAddr::V4(ip)),
        Protocol::Ip6(ip) => Some(IpAddr::V6(ip)),
        _ => None,
    });
    match ip {
        None => 1, // DNS names, onion addresses
        Some(IpAddr::V4(ip)) if ip.is_loopback() || ip.is_link_local() || ip.is_unspecified() => 3,
        Some(IpAddr::V6(ip)) if ip.is_loopback() || ip.is_unicast_link_local() || ip.is_unspecified() => 3,
        Some(IpAddr::V4(ip)) if ip.is_private() || ip.octets()[0] == 100 && ip.octets()[1] & 0xc0 == 64 => 2,
        // Outside global unicast (2000::/3): unique local, and overlays like Yggdrasil (200::/7).
        Some(IpAddr::V6(ip)) if ip.segments()[0] & 0xe000 != 0x2000 => 2,
        Some(_) => 1,
    }
}

/// What to dial a peer on: its loopback and link-local addresses only if it has no other direct
/// (public or private) one. Those reach a node on our own host, often one on the same port as the
/// peer's (4001), even ourselves: its connection comes up first, with the wrong peer id, and
/// fails the whole dial. Relay circuits don't count: one says nothing about where the peer is.
pub(crate) fn dial_addrs(mut addrs: Vec<Multiaddr>) -> Vec<Multiaddr> {
    if addrs.iter().any(|a| matches!(rank(a), 1 | 2)) {
        addrs.retain(|a| rank(a) < 3);
    }
    addrs
}

/// A confirmed address that makes us reachable without a relay: public IPv4 or IPv6, a DNS name or
/// an onion address. A private or CGNAT address doesn't count, though a LAN peer's AutoNAT or a
/// double-NATed router's UPnP may confirm one.
pub(crate) fn reachable(addr: &Multiaddr) -> bool {
    rank(addr) == 1
}

/// A confirmed address that makes us worth relaying through: public IPv4 or IPv6, or a DNS name.
pub(crate) fn publicly_reachable(addr: &Multiaddr) -> bool {
    reachable(addr) && !addr.iter().any(|p| matches!(p, Protocol::Onion3(_)))
}

/// The addresses to publish: deduplicated, best first, at most [`MAX_RECORD_ADDRS`]. Within a
/// rank, IP families and transports take turns, so dozens of IPv6 addresses on one transport
/// can't crowd out IPv4 or QUIC.
pub(crate) fn record_addrs(addrs: Vec<Multiaddr>) -> Vec<Multiaddr> {
    let mut seen = std::collections::HashSet::new();
    let mut turns = std::collections::HashMap::new();
    let mut keyed: Vec<_> = addrs
        .into_iter()
        .filter(|a| seen.insert(a.clone()))
        .map(|a| {
            let kind = (
                rank(&a),
                a.iter().any(|p| matches!(p, Protocol::Ip6(_))),
                a.iter().any(|p| matches!(p, Protocol::Udp(_))),
            );
            let turn = turns.entry(kind).or_insert(0usize);
            *turn += 1;
            ((kind.0, *turn, kind.1, kind.2), a)
        })
        .collect();
    keyed.sort_by_key(|(key, _)| *key);
    keyed.into_iter().map(|(_, a)| a).take(MAX_RECORD_ADDRS).collect()
}

/// Direct addresses in a hint, at most.
pub(crate) const HINT_DIRECT_ADDRS: usize = 4;

/// What a hint names, so it stays short enough to copy and paste: one circuit per relay and our
/// confirmed public addresses. Only a node with neither (a LAN, tests) falls back to its best
/// listen addresses, loopback last. `connect` resolves the full record if these fail.
pub(crate) fn hint_addrs(listen: Vec<Multiaddr>, external: Vec<Multiaddr>) -> Vec<Multiaddr> {
    let mut relays = std::collections::HashSet::new();
    let circuits = record_addrs(listen.clone()).into_iter().filter(|a| match relay_of(a) {
        Some(relay) => relays.insert(relay),
        None => false,
    });
    let public = record_addrs(external).into_iter().filter(|a| rank(a) == 1).take(HINT_DIRECT_ADDRS);
    let picked: Vec<_> = circuits.chain(public).collect();
    if !picked.is_empty() {
        return picked;
    }
    record_addrs(listen).into_iter().take(HINT_DIRECT_ADDRS).collect()
}

/// The relay a circuit address goes through.
fn relay_of(addr: &Multiaddr) -> Option<PeerId> {
    if !addr.iter().any(|p| p == Protocol::P2pCircuit) {
        return None;
    }
    addr.iter().find_map(|p| match p {
        Protocol::P2p(id) => Some(id),
        _ => None,
    })
}

pub(crate) fn kad_key(peer: &PeerId) -> kad::RecordKey {
    kad::RecordKey::new(&[KEY_PREFIX, &peer.to_bytes()].concat())
}

/// A DHT record is acceptable if it's signed by the peer its key names and not older than
/// `stored` (servers replicate what they hold, so the same record comes back).
pub(crate) fn acceptable(record: &kad::Record, stored: Option<&kad::Record>) -> bool {
    let Ok((peer, new)) = verify(&record.value) else { return false };
    if record.key != kad_key(&peer) || !new.fresh() {
        return false;
    }
    let older = stored.and_then(|s| verify(&s.value).ok()).map(|(_, old)| old.seq);
    older.is_none_or(|seq| new.seq >= seq)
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

/// Where an address is, for diversity (plans/relay-selection.md, §1): its public IPv4 /16 or IPv6
/// /32 (I2P's masks), or its DNS name. Loopback, private, link-local, onion and circuit addresses
/// have none, so they never clash: LAN setups and tests on one host stay as they are.
/// IPv4-mapped IPv6 counts as IPv4 (freenet-core learned that one the hard way).
pub(crate) fn group(addr: &Multiaddr) -> Option<String> {
    use std::net::IpAddr;
    if addr.iter().any(|p| p == Protocol::P2pCircuit) {
        return None;
    }
    let ip = addr.iter().find_map(|p| match p {
        Protocol::Ip4(ip) => Some(Ok(IpAddr::V4(ip))),
        Protocol::Ip6(ip) => Some(Ok(ip.to_ipv4_mapped().map_or(IpAddr::V6(ip), IpAddr::V4))),
        Protocol::Dns(name) | Protocol::Dns4(name) | Protocol::Dns6(name) | Protocol::Dnsaddr(name) => Some(Err(name.to_lowercase())),
        _ => None,
    })?;
    match ip {
        Err(name) => Some(format!("dns:{name}")),
        Ok(ip) if rank(&Multiaddr::from(ip)) != 1 => None,
        Ok(IpAddr::V4(ip)) => Some(format!("ip4:{}.{}", ip.octets()[0], ip.octets()[1])),
        Ok(IpAddr::V6(ip)) => Some(format!("ip6:{:x}:{:x}", ip.segments()[0], ip.segments()[1])),
    }
}

/// The group of a relay operator's family (see `announce::Family`).
pub(crate) fn family_group(family: PeerId) -> String {
    format!("family:{family}")
}

/// The groups of every address in `addrs`.
pub(crate) fn groups<'a>(addrs: impl IntoIterator<Item = &'a Multiaddr>) -> std::collections::BTreeSet<String> {
    addrs.into_iter().filter_map(group).collect()
}

/// `items` reordered so that each one whose groups meet those of the items before it (or `taken`)
/// moves behind every one that doesn't, order kept otherwise. Picking the first n that work then
/// spreads them over subnets and operators, and still finds n when it can't.
pub(crate) fn diversify<T>(
    items: Vec<T>,
    mut taken: std::collections::BTreeSet<String>,
    groups: impl Fn(&T) -> std::collections::BTreeSet<String>,
) -> Vec<T> {
    let (mut apart, mut clashing) = (Vec::new(), Vec::new());
    for item in items {
        let g = groups(&item);
        if g.is_disjoint(&taken) {
            taken.extend(g);
            apart.push(item);
        } else {
            clashing.push(item);
        }
    }
    apart.extend(clashing);
    apart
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

    #[test]
    fn records_of_hosts_with_many_addresses_stay_small_and_lead_with_circuits() {
        let key = Keypair::generate_ed25519();
        let (peer, relay) = (key.public().to_peer_id(), PeerId::random());
        let mut addrs: Vec<Multiaddr> = vec!["/ip4/127.0.0.1/udp/1/quic-v1".parse().unwrap(), "/ip4/192.168.1.2/udp/1/quic-v1".parse().unwrap()];
        for i in 0..70u16 {
            addrs.push(format!("/ip6/2001:db8::{i:x}/udp/58504/quic-v1").parse().unwrap());
            addrs.push(format!("/ip6/2001:db8::{i:x}/tcp/58504").parse().unwrap());
        }
        addrs.push(format!("/ip4/65.21.82.174/udp/4001/quic-v1/p2p/{relay}/p2p-circuit/p2p/{peer}").parse().unwrap());
        addrs.push(addrs[3].clone()); // duplicate
        let picked = record_addrs(addrs);
        assert_eq!(picked.len(), MAX_RECORD_ADDRS);
        assert_eq!(rank(&picked[0]), 0, "circuit first");
        assert!(!picked.iter().any(|a| rank(a) == 3), "loopback cut first");
        let quic = picked.iter().filter(|a| a.iter().any(|p| matches!(p, Protocol::Udp(_)))).count();
        assert!(quic >= 15 && picked.len() - quic >= 15, "QUIC and TCP share the slots: {quic} QUIC");
        assert!(reachable(&"/ip4/1.2.3.4/udp/1/quic-v1".parse().unwrap()));
        assert!(reachable(&"/ip6/2a01:4f9::1/udp/1/quic-v1".parse().unwrap()));
        assert!(!reachable(&"/ip4/192.168.1.5/udp/1/quic-v1".parse().unwrap()));
        assert!(!reachable(&"/ip4/100.64.0.1/udp/1/quic-v1".parse().unwrap()));
        assert!(!reachable(&"/ip6/fd00::1/udp/1/quic-v1".parse().unwrap()));
        assert!(!reachable(&"/ip6/201:39a5::1/udp/1/quic-v1".parse().unwrap()));
        let signed = sign(&key, &picked);
        assert!(signed.len() < 8 * 1024, "{} bytes", signed.len());
        assert_eq!(rank(&"/ip4/192.168.1.2/tcp/1".parse().unwrap()), 2);
        let addrs = |a: &[&str]| a.iter().map(|a| a.parse().unwrap()).collect::<Vec<Multiaddr>>();
        let (loopback, public) = ("/ip4/127.0.0.1/udp/4001/quic-v1", "/ip4/198.51.100.11/udp/4001/quic-v1");
        assert_eq!(dial_addrs(addrs(&[loopback, public, "/ip6/fe80::1/tcp/1"])), addrs(&[public]), "not ours to dial");
        assert_eq!(dial_addrs(addrs(&[loopback])), addrs(&[loopback]), "a peer on this host");
        let circuit = "/ip4/198.51.100.11/tcp/4001/p2p/12D3KooWK2pLqKQYZ4AEgZaQS9NV8fw3PTGn7n8ZvwnzHnTqpkSP/p2p-circuit";
        assert_eq!(dial_addrs(addrs(&[circuit, loopback])), addrs(&[circuit, loopback]), "a circuit says nothing of where it is");
        assert_eq!(rank(&"/ip6/fe80::1/tcp/1".parse().unwrap()), 3);
        assert_eq!(rank(&"/dns4/example.com/tcp/1".parse().unwrap()), 1);
    }

    #[test]
    fn hints_name_one_circuit_per_relay_and_public_addresses_only() {
        let key = Keypair::generate_ed25519();
        let peer = key.public().to_peer_id();
        let mut listen: Vec<Multiaddr> = vec!["/ip4/127.0.0.1/tcp/1".parse().unwrap(), "/ip4/192.168.1.2/udp/1/quic-v1".parse().unwrap()];
        for i in 0..40u16 {
            listen.push(format!("/ip6/2001:db8::{i:x}/udp/1/quic-v1").parse().unwrap());
        }
        for relay in [PeerId::random(), PeerId::random()] {
            for base in ["/ip4/65.21.82.174/udp/4001/quic-v1", "/ip4/65.21.82.174/tcp/4001", "/ip6/2a01:4f9::1/tcp/4001"] {
                listen.push(format!("{base}/p2p/{relay}/p2p-circuit/p2p/{peer}").parse().unwrap());
            }
        }
        let external: Vec<Multiaddr> = vec!["/ip4/203.0.113.7/udp/1/quic-v1".parse().unwrap(), "/ip4/10.0.0.2/tcp/1".parse().unwrap()];
        let picked = hint_addrs(listen.clone(), external);
        assert_eq!(picked.len(), 3, "{picked:?}");
        assert_eq!(picked.iter().filter(|a| relay_of(a).is_some()).count(), 2);
        assert!(picked.contains(&"/ip4/203.0.113.7/udp/1/quic-v1".parse().unwrap()));

        let hint = encode_hint(&sign_hint(&key, &picked));
        assert!(hint.len() < 600, "{} chars: {hint}", hint.len());
        let (p, got) = decode_hint(&hint).unwrap();
        assert_eq!(p, peer);
        assert_eq!(got.len(), 3);
        assert!(got.iter().all(|a| a.iter().last() == Some(Protocol::P2p(peer))), "{got:?}");

        // Nothing public yet: the best listen addresses, loopback last.
        let lan = hint_addrs(listen[..2].to_vec(), vec![]);
        assert_eq!(lan, vec![listen[1].clone(), listen[0].clone()]);
    }

    #[test]
    fn groups_mask_public_addresses_and_diversify_keeps_order() {
        let g = |s: &str| group(&s.parse().unwrap());
        assert_eq!(g("/ip4/65.21.82.174/udp/4001/quic-v1"), Some("ip4:65.21".into()));
        assert_eq!(g("/ip4/65.21.1.1/tcp/1"), g("/ip4/65.21.200.9/tcp/2"));
        assert_eq!(g("/ip6/2001:db8:1:2::1/tcp/1"), Some("ip6:2001:db8".into()));
        assert_eq!(g("/ip6/::ffff:65.21.3.4/tcp/1"), Some("ip4:65.21".into()), "IPv4-mapped is IPv4");
        assert_eq!(g("/dns4/Relay.Example/tcp/443/tls/ws"), Some("dns:relay.example".into()));
        for none in ["/ip4/127.0.0.1/tcp/1", "/ip4/192.168.1.2/tcp/1", "/ip6/fe80::1/tcp/1", "/ip4/100.64.0.1/tcp/1"] {
            assert_eq!(g(none), None, "{none}");
        }
        let circuit = format!("/ip4/65.21.82.174/tcp/1/p2p/{}/p2p-circuit", PeerId::random());
        assert_eq!(g(&circuit), None);

        let a = |s: &str| -> Multiaddr { s.parse().unwrap() };
        let items = vec![(1, a("/ip4/65.21.1.1/tcp/1")), (2, a("/ip4/65.21.2.2/tcp/1")), (3, a("/ip4/1.2.3.4/tcp/1")), (4, a("/ip4/10.0.0.1/tcp/1"))];
        let order: Vec<u8> = diversify(items.clone(), Default::default(), |(_, addr)| groups([addr])).into_iter().map(|(n, _)| n).collect();
        assert_eq!(order, vec![1, 3, 4, 2], "the second 65.21 goes last; private addresses never clash");
        let taken = groups([&a("/ip4/1.2.9.9/tcp/1")]);
        let order: Vec<u8> = diversify(items, taken, |(_, addr)| groups([addr])).into_iter().map(|(n, _)| n).collect();
        assert_eq!(order, vec![1, 4, 2, 3], "what's already taken counts too");
    }
}
