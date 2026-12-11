//! Moving peers off Tor: a peer we reach only over Tor (its onion address was the one that
//! answered, or it dialled ours) gets a clearnet connection when one can be had, directly or
//! through a relay we don't reach over Tor ourselves, and the Tor connection is closed so its
//! channels resume on the faster path. Channels that asked for Tor only (`TorPolicy::Only`)
//! keep it. Onion-only nodes never do this: they have no clearnet.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use libp2p::{Multiaddr, PeerId};

use crate::{is_onion, lock, relay_of, rt, ConnectionKind, Node, TorPolicy, WeakNode};

/// How often to look for peers reached only over Tor (±50%).
pub(crate) const EVERY: Duration = Duration::from_secs(60);
/// After a failed upgrade, the peer is left alone for this long, doubling up to `BACKOFF_MAX`.
const BACKOFF: Duration = Duration::from_secs(2 * 60);
const BACKOFF_MAX: Duration = Duration::from_secs(30 * 60);

/// Peers waiting out a failed upgrade, and peers with an attempt running: attempts run side by
/// side, so one slow peer (lookups, dial timeouts) doesn't hold up the others.
#[derive(Default)]
struct Attempts {
    backoff: HashMap<PeerId, (rt::Instant, Duration)>,
    running: HashSet<PeerId>,
}

pub(crate) fn spawn(node: WeakNode, every: Duration) {
    rt::spawn(async move {
        let attempts: crate::Shared<Attempts> = Default::default();
        loop {
            rt::sleep(every.mul_f64(0.5 + (crate::random_u64() % 1000) as f64 / 1000.0)).await;
            let Some(node) = node.upgrade() else { return };
            let Ok(status) = node.status().await else { return };
            let mut kinds: HashMap<PeerId, Vec<ConnectionKind>> = HashMap::new();
            for c in status.connections {
                kinds.entry(c.peer).or_default().push(c.kind);
            }
            let tor_only: HashSet<PeerId> = kinds.iter().filter(|(_, k)| k.iter().all(|k| *k == ConnectionKind::Tor)).map(|(p, _)| *p).collect();
            let now = rt::Instant::now();
            let due: Vec<PeerId> = {
                let mut a = lock(&attempts);
                a.backoff.retain(|peer, (until, _)| tor_only.contains(peer) || *until > now);
                let due: Vec<PeerId> = tor_only
                    .iter()
                    .filter(|p| !a.running.contains(p) && a.backoff.get(p).is_none_or(|(until, _)| *until <= now))
                    .copied()
                    .collect();
                a.running.extend(due.iter().copied());
                due
            };
            for peer in due {
                let (node, attempts, tor_relays) = (node.clone(), attempts.clone(), tor_only.clone());
                rt::spawn(async move {
                    let outcome = node.upgrade_from_tor(peer, &tor_relays).await;
                    let mut a = lock(&attempts);
                    a.running.remove(&peer);
                    match outcome {
                        Ok(true) => {
                            a.backoff.remove(&peer);
                        }
                        outcome => {
                            if let Err(e) = outcome {
                                tracing::debug!(%peer, error = %e, "no clearnet path to a peer we reach over Tor yet");
                            }
                            let wait = a.backoff.get(&peer).map_or(BACKOFF, |(_, last)| (*last * 2).min(BACKOFF_MAX));
                            a.backoff.insert(peer, (rt::Instant::now() + wait, wait));
                        }
                    }
                });
            }
        }
    });
}

impl Node {
    /// Dials `peer`, which we reach only over Tor, on clearnet: what we remember, its PeerBook
    /// entry and a fresh lookup, minus onion addresses and circuits through relays in
    /// `tor_relays` (we reach those over Tor: the circuit would run over Tor too). Once that
    /// works, closes the Tor connections unless a channel to `peer` wants Tor only. Whether it
    /// got a clearnet connection.
    pub(crate) async fn upgrade_from_tor(&self, peer: PeerId, tor_relays: &HashSet<PeerId>) -> crate::Result<bool> {
        let mut addrs: Vec<Multiaddr> = lock(&self.resumable).addrs.get(&peer).cloned().unwrap_or_default();
        addrs.extend(lock(&self.peer_book).peers.get(&peer).map(|k| k.addrs.clone()).unwrap_or_default());
        addrs.extend(self.resolve(peer).await.unwrap_or_default());
        let mut seen = HashSet::new();
        addrs.retain(|a| seen.insert(a.clone()) && !is_onion(a) && relay_of(a).is_none_or(|(relay, _)| !tor_relays.contains(&relay)));
        if addrs.is_empty() {
            return Ok(false);
        }
        self.dial_with(peer, addrs, TorPolicy::Never).await?;
        tracing::info!(%peer, "reached a peer on clearnet that we only reached over Tor");
        if lock(&self.resumable).wants_tor(peer) {
            return Ok(true);
        }
        let (reply, rx) = tokio::sync::oneshot::channel();
        self.command(crate::Command::Connections { peer, reply }).await?;
        for (id, info) in rx.await.map_err(|_| crate::Error::Shutdown)? {
            if info.kind == ConnectionKind::Tor {
                self.command(crate::Command::Close(id)).await?;
            }
        }
        Ok(true)
    }
}
