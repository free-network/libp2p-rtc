//! Topic relaying: relays carry app topics for peers behind NAT, and charge for it.
//!
//! Only nodes subscribed to a gossipsub topic forward it, and peers behind NAT are connected to
//! little but their relays. So a node tells each relay it holds a reservation on which app
//! topics it uses (`Join`, every [`REJOIN`] and when they change), and the relay subscribes to
//! them for it. Relays carrying a topic find each other as DHT providers of [`provider_key`]
//! and connect, so the topic's messages cross between relays and reach every client.
//!
//! A relay that doesn't use a topic itself charges for carrying it: the peer that hands it a
//! message pays its size times the peers the relay forwards it to, in the same ledger as
//! circuits (`Ledger::record_relayed`). Messages from other relays are free (they were charged
//! where they entered), and so is traffic on topics the relay's own apps use. Past the
//! allowance a `Join` is answered with `Pay`, and the node buys credit with proof-of-work as for
//! circuits; a whole allowance further the relay drops the peer's messages.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use libp2p::gossipsub::{IdentTopic, TopicHash};
use libp2p::{kad, PeerId, StreamProtocol};
use serde::{Deserialize, Serialize};

pub(crate) const PROTOCOL: StreamProtocol = StreamProtocol::new("/libp2p-rtc/topic-relay/1");
/// How often a node tells its relays its topics again; relays forget a peer's topics after
/// [`FORGET_AFTER`] without hearing from it.
pub(crate) const REJOIN: Duration = Duration::from_secs(30);
pub(crate) const FORGET_AFTER: Duration = Duration::from_secs(95);
/// Topics one peer may have a relay carry, and topics a relay carries in all.
pub(crate) const MAX_TOPICS_PER_PEER: usize = 16;
pub(crate) const MAX_CARRIED: usize = 1024;
/// How often a relay re-announces itself as a provider of its topics and looks for other
/// providers, and how many of them it keeps a connection to per topic.
pub(crate) const PROVIDE_EVERY: Duration = Duration::from_secs(5 * 60);
pub(crate) const LINKS: usize = 3;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Join {
    /// Every app topic the peer wants carried; replaces what it asked before (empty: none).
    pub topics: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Joined {
    Joined,
    /// Carrying on, but the peer is past its allowance: it should buy at least `owed` bytes.
    Pay { owed: u64 },
    Refused(String),
}

/// The DHT key relays carrying `topic` provide.
pub(crate) fn provider_key(topic: &str) -> kad::RecordKey {
    kad::RecordKey::new(&format!("/libp2p-rtc/topic-providers{topic}"))
}

/// Whether a DHT key is one of [`provider_key`]'s, the only provider records nodes store.
pub(crate) fn is_provider_key(key: &kad::RecordKey) -> bool {
    key.as_ref().starts_with(b"/libp2p-rtc/topic-providers/")
}

/// What a peer pays for a message of `len` bytes we forward to `forwarded` peers.
pub(crate) fn charge(len: usize, forwarded: usize) -> u64 {
    (len as u64).saturating_mul(forwarded as u64)
}

/// The topics a relay carries for its peers.
#[derive(Default)]
pub(crate) struct Carried {
    topics: HashMap<TopicHash, (String, HashSet<PeerId>)>,
    peers: HashMap<PeerId, (Vec<TopicHash>, crate::rt::Instant)>,
}

/// What changed: topics now carried that weren't, and topics no longer carried.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Change {
    pub added: Vec<(TopicHash, String)>,
    pub removed: Vec<(TopicHash, String)>,
}

impl Carried {
    /// Replaces the topics `peer` wants carried.
    pub fn join(&mut self, peer: PeerId, topics: &[String], now: crate::rt::Instant) -> Result<Change, String> {
        if topics.len() > MAX_TOPICS_PER_PEER {
            return Err(format!("at most {MAX_TOPICS_PER_PEER} topics per peer"));
        }
        let mut wanted = Vec::new();
        for topic in topics {
            let ident: IdentTopic = crate::app_topic(topic).map_err(|e| e.to_string())?;
            wanted.push((ident.hash(), topic.clone()));
        }
        let new = wanted.iter().filter(|(hash, _)| !self.topics.contains_key(hash)).count();
        if self.topics.len() + new > MAX_CARRIED {
            return Err(format!("carrying {MAX_CARRIED} topics already"));
        }
        let mut change = self.leave(peer);
        for (hash, name) in wanted {
            let entry = self.topics.entry(hash.clone()).or_insert_with(|| (name.clone(), HashSet::new()));
            entry.1.insert(peer);
            let removed = change.removed.iter().position(|(h, _)| *h == hash);
            match removed {
                Some(i) => drop(change.removed.remove(i)), // carried before and still
                None if entry.1.len() == 1 => change.added.push((hash.clone(), name)),
                None => {}
            }
            let (hashes, _) = self.peers.entry(peer).or_insert_with(|| (Vec::new(), now));
            hashes.push(hash);
        }
        if let Some((_, seen)) = self.peers.get_mut(&peer) {
            *seen = now;
        }
        Ok(change)
    }

    /// Forgets `peer`'s topics (it disconnected, or asked for none).
    pub fn leave(&mut self, peer: PeerId) -> Change {
        let mut change = Change::default();
        for hash in self.peers.remove(&peer).map(|(h, _)| h).unwrap_or_default() {
            if let Some((name, peers)) = self.topics.get_mut(&hash) {
                peers.remove(&peer);
                if peers.is_empty() {
                    change.removed.push((hash.clone(), name.clone()));
                    self.topics.remove(&hash);
                }
            }
        }
        change
    }

    /// Forgets peers we haven't heard from in [`FORGET_AFTER`].
    pub fn expire(&mut self, now: crate::rt::Instant) -> Change {
        let stale: Vec<PeerId> = self.peers.iter().filter(|(_, (_, seen))| now.duration_since(*seen) > FORGET_AFTER).map(|(p, _)| *p).collect();
        let mut change = Change::default();
        for peer in stale {
            let left = self.leave(peer);
            change.removed.extend(left.removed);
        }
        change
    }

    pub fn carries(&self, topic: &TopicHash) -> bool {
        self.topics.contains_key(topic)
    }

    pub fn topics(&self) -> impl Iterator<Item = (&TopicHash, &str)> {
        self.topics.iter().map(|(hash, (name, _))| (hash, name.as_str()))
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.topics.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(change: &[(TopicHash, String)]) -> Vec<&str> {
        let mut names: Vec<&str> = change.iter().map(|(_, n)| n.as_str()).collect();
        names.sort();
        names
    }

    #[test]
    fn topics_are_carried_while_any_peer_wants_them() {
        let (a, b) = (PeerId::random(), PeerId::random());
        let now = crate::rt::Instant::now();
        let mut carried = Carried::default();
        let change = carried.join(a, &["/x/1".into(), "/y/1".into()], now).unwrap();
        assert_eq!(names(&change.added), ["/x/1", "/y/1"]);
        assert!(carried.join(b, &["/x/1".into()], now).unwrap() == Change::default(), "already carried");

        // A drops /x/1: B still wants it, so nothing changes; then A drops /y/1 too.
        assert_eq!(carried.join(a, &["/y/1".into()], now).unwrap(), Change::default());
        assert_eq!(names(&carried.join(a, &[], now).unwrap().removed), ["/y/1"]);
        assert_eq!(names(&carried.leave(b).removed), ["/x/1"]);
        assert_eq!(carried.len(), 0);

        assert!(carried.join(a, &["no-slash".into()], now).is_err());
        let many: Vec<String> = (0..=MAX_TOPICS_PER_PEER).map(|i| format!("/t/{i}")).collect();
        assert!(carried.join(a, &many, now).is_err());
    }

    #[test]
    fn silent_peers_are_forgotten() {
        let a = PeerId::random();
        let then = crate::rt::Instant::now();
        let mut carried = Carried::default();
        carried.join(a, &["/x/1".into()], then).unwrap();
        assert_eq!(carried.expire(then + REJOIN), Change::default());
        assert_eq!(names(&carried.expire(then + FORGET_AFTER + Duration::from_secs(1)).removed), ["/x/1"]);
    }

    #[test]
    fn forwarding_costs_size_times_fanout() {
        assert_eq!(charge(1000, 3), 3000);
        assert_eq!(charge(1000, 0), 0);
    }
}
