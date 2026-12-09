//! Relay discovery: relays periodically flood a signed record of their addresses on a floodsub
//! topic every node subscribes to, so peers learn relays (and their limits and credit terms) from
//! whoever they're connected to.

use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use libp2p::core::signed_envelope::SignedEnvelope;
use libp2p::core::transport::PortUse;
use libp2p::core::Endpoint;
use libp2p::floodsub;
use libp2p::identity::Keypair;
use libp2p::multiaddr::Protocol;
use libp2p::swarm::{
    ConnectionDenied, ConnectionId, FromSwarm, NetworkBehaviour, THandler, THandlerInEvent, THandlerOutEvent, ToSwarm,
};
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

pub(crate) fn topic() -> floodsub::Topic {
    floodsub::Topic::new(TOPIC)
}

const DOMAIN: &str = "libp2p-rtc-relay-announcement";
const PAYLOAD_TYPE: &[u8] = b"/libp2p-rtc/relay-announcement/1";

/// What a relay announces: where to reach it and what it offers. Signed by the relay's key.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Announcement {
    /// When it was made (unix seconds); stale ones are dropped.
    pub seq: u64,
    /// Dialable addresses, each ending in `/p2p/<relay>`.
    pub addrs: Vec<Multiaddr>,
    pub limits: RelayLimits,
}

pub(crate) fn encode(key: &Keypair, addrs: Vec<Multiaddr>, limits: &RelayLimits) -> Option<Vec<u8>> {
    let id = key.public().to_peer_id();
    let addrs: Vec<Multiaddr> = addrs.into_iter().filter_map(|a| dialable(a, id)).collect();
    if addrs.is_empty() {
        return None;
    }
    let announcement = Announcement { seq: now(), addrs, limits: limits.clone() };
    let payload = serde_json::to_vec(&announcement).expect("announcement serializes");
    match SignedEnvelope::new(key, DOMAIN.into(), PAYLOAD_TYPE.to_vec(), payload) {
        Ok(envelope) => Some(envelope.into_protobuf_encoding()),
        Err(e) => {
            tracing::warn!(%e, "signing relay announcement failed");
            None
        }
    }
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

/// Floodsub that never dials. Floodsub only sends to peers in its "partial view" and redials
/// every such peer when its connection closes, which would undo idle timeouts and hole punching's
/// relay hang-ups. We put each connected peer in the view and drop floodsub's dials.
pub(crate) struct Floodsub(pub floodsub::Behaviour);

impl NetworkBehaviour for Floodsub {
    type ConnectionHandler = <floodsub::Behaviour as NetworkBehaviour>::ConnectionHandler;
    type ToSwarm = floodsub::Event;

    fn handle_established_inbound_connection(
        &mut self,
        id: ConnectionId,
        peer: PeerId,
        local_addr: &Multiaddr,
        remote_addr: &Multiaddr,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        self.0.handle_established_inbound_connection(id, peer, local_addr, remote_addr)
    }

    fn handle_established_outbound_connection(
        &mut self,
        id: ConnectionId,
        peer: PeerId,
        addr: &Multiaddr,
        role_override: Endpoint,
        port_use: PortUse,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        self.0.handle_established_outbound_connection(id, peer, addr, role_override, port_use)
    }

    fn on_swarm_event(&mut self, event: FromSwarm) {
        self.0.on_swarm_event(event)
    }

    fn on_connection_handler_event(&mut self, peer: PeerId, id: ConnectionId, event: THandlerOutEvent<Self>) {
        self.0.on_connection_handler_event(peer, id, event)
    }

    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        loop {
            match self.0.poll(cx) {
                Poll::Ready(ToSwarm::Dial { .. }) => continue,
                other => return other,
            }
        }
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
        let limits = RelayLimits { max_circuits: 1024, ..RelayLimits::default() };
        let bytes = encode(&key, addrs, &limits).unwrap();
        let (relay, got) = decode(&bytes).unwrap();
        assert_eq!(relay, id);
        assert_eq!(got.limits, limits);
        let want: Vec<Multiaddr> = vec![
            format!("/ip4/203.0.113.7/udp/4001/quic-v1/p2p/{id}").parse().unwrap(),
            format!("/ip4/203.0.113.7/tcp/4001/p2p/{id}").parse().unwrap(),
        ];
        assert_eq!(got.addrs, want);

        let mut tampered = bytes.clone();
        let i = tampered.len() - 40; // inside the payload or signature
        tampered[i] ^= 1;
        assert!(decode(&tampered).is_err());

        assert!(encode(&key, vec![], &limits).is_none());
        let now = now();
        assert!(fresh(now) && !fresh(now - TTL.as_secs() - 1) && !fresh(now + SKEW.as_secs() + 1));
    }
}
