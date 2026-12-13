//! Relay tests (plans/relay-selection.md, §4, after I2P's tunnel tests): a node checks that a
//! relay it holds a reservation on really carries circuits to it, by having a helper, a peer it's
//! directly connected to, dial its circuit address through that relay and send a nonce. The node is
//! at the receiving end, so it can tell whether the relay carried the circuit, which an ordinary
//! failing circuit can't tell it (the dialler may just be offline).
//!
//! Wire, on raw streams of [`PROTOCOL`]; every stream starts with a kind byte:
//! - [`ASK`] (tester to helper, on their direct connection): `u16 len (BE) | circuit address
//!   bytes | 16-byte nonce`. The helper answers one byte, [`Answer`], after trying.
//! - [`NONCE`] (helper to tester, on the connection through the relay): the 16-byte nonce, then
//!   [`FILL`] bytes, which the tester reads to the end.
//!
//! A helper dials only circuit addresses that end in the asker's own peer id, so it can't be aimed
//! at anyone else, and tests each (asker, relay) at most every [`PER_RELAY`].

use std::collections::HashMap;
use std::time::Duration;

use futures::{AsyncReadExt, AsyncWriteExt};
use libp2p::multiaddr::Protocol;
use libp2p::swarm::ConnectionId;
use libp2p::{Multiaddr, PeerId};
use tokio::sync::oneshot;

use crate::{lock, rt, ConnectionKind, Node, Shared};

pub(crate) const PROTOCOL: &str = "/libp2p-rtc/relay-test/1";
const ASK: u8 = 1;
const NONCE: u8 = 2;
/// Bytes a helper sends after the nonce: enough to see a relay carry data, not just set up a circuit.
const FILL: usize = 64 * 1024;
/// How often a helper tests one asker's relay at most.
const PER_RELAY: Duration = Duration::from_secs(10 * 60);
/// How long a test may take, before RTTs (see [`test`]).
const TIMEOUT: Duration = Duration::from_secs(10);

/// What a helper reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Answer {
    /// It reached us through the relay and sent the nonce.
    Sent = 0,
    /// It reached the relay, which wouldn't carry the circuit.
    Refused = 1,
    /// It couldn't reach the relay: no verdict.
    Unreachable = 2,
    /// It won't test (rate limit, a bad request).
    Declined = 3,
}

impl Answer {
    fn from_u8(b: u8) -> Answer {
        match b {
            0 => Answer::Sent,
            1 => Answer::Refused,
            2 => Answer::Unreachable,
            _ => Answer::Declined,
        }
    }
}

/// Nonces of our tests in flight, each waiting for the connection its stream came on.
pub(crate) type Pending = Shared<HashMap<[u8; 16], oneshot::Sender<(PeerId, ConnectionId)>>>;

/// Serves both sides: helping peers test their relays, and receiving the nonces of our own tests.
pub(crate) fn serve(node: &Node, pending: Pending) -> crate::Result<()> {
    let mut incoming = node.accept_raw(PROTOCOL)?;
    let weak = node.downgrade();
    let tested: Shared<HashMap<(PeerId, PeerId), rt::Instant>> = Shared::default();
    rt::spawn(async move {
        // Ends once the node is gone (with it, the sender of `incoming`).
        while let Some(mut stream) = incoming.next().await {
            let mut kind = [0u8; 1];
            let pending = pending.clone();
            match rt::timeout(TIMEOUT, stream.read_exact(&mut kind)).await {
                Ok(Ok(())) if kind[0] == NONCE => {
                    rt::spawn(async move {
                        let mut nonce = [0u8; 16];
                        let mut fill = Vec::new();
                        let read = async {
                            stream.read_exact(&mut nonce).await?;
                            (&mut stream).take(FILL as u64).read_to_end(&mut fill).await
                        };
                        if rt::timeout(TIMEOUT, read).await.is_ok_and(|r| r.is_ok()) && fill.len() == FILL {
                            let waiting = lock(&pending).remove(&nonce);
                            if let (Some(tx), Some(connection)) = (waiting, stream.connection) {
                                let _ = tx.send((stream.peer(), connection));
                            }
                        }
                    });
                }
                Ok(Ok(())) if kind[0] == ASK => {
                    let Some(node) = weak.upgrade() else { return };
                    let asker = stream.peer();
                    let tested = tested.clone();
                    rt::spawn(async move {
                        let answer = match read_ask(&mut stream, asker).await {
                            Some((circuit, relay, nonce)) if fresh_test(&tested, asker, relay) => help(&node, asker, circuit, relay, nonce).await,
                            _ => Answer::Declined,
                        };
                        let _ = stream.write_all(&[answer as u8]).await;
                        let _ = stream.close().await;
                    });
                }
                _ => {} // dropping the stream resets it
            }
        }
    });
    Ok(())
}

/// Whether we haven't tested `relay` for `asker` within [`PER_RELAY`]; notes this test if so.
fn fresh_test(tested: &Shared<HashMap<(PeerId, PeerId), rt::Instant>>, asker: PeerId, relay: PeerId) -> bool {
    let mut tested = lock(tested);
    let now = rt::Instant::now();
    tested.retain(|_, at| now.duration_since(*at) < PER_RELAY);
    tested.insert((asker, relay), now).is_none()
}

/// An ask: a circuit address through some relay to the asker itself, and the nonce.
async fn read_ask(stream: &mut crate::RawStream, asker: PeerId) -> Option<(Multiaddr, PeerId, [u8; 16])> {
    let read = async {
        let mut len = [0u8; 2];
        stream.read_exact(&mut len).await.ok()?;
        let len = usize::from(u16::from_be_bytes(len));
        if len > 1024 {
            return None;
        }
        let mut addr = vec![0u8; len];
        stream.read_exact(&mut addr).await.ok()?;
        let mut nonce = [0u8; 16];
        stream.read_exact(&mut nonce).await.ok()?;
        Some((Multiaddr::try_from(addr).ok()?, nonce))
    };
    let (circuit, nonce) = rt::timeout(TIMEOUT, read).await.ok()??;
    let relay = circuit_relay(&circuit, asker)?;
    Some((circuit, relay, nonce))
}

/// The relay of `circuit`, if it's `/…/p2p/<relay>/p2p-circuit/p2p/<target>`.
fn circuit_relay(circuit: &Multiaddr, target: PeerId) -> Option<PeerId> {
    let parts: Vec<Protocol> = circuit.iter().collect();
    match parts.as_slice() {
        [.., Protocol::P2p(relay), Protocol::P2pCircuit, Protocol::P2p(to)] if *to == target && *relay != target => Some(*relay),
        _ => None,
    }
}

/// The relay's own address: `circuit` up to `/p2p/<relay>`.
fn relay_addr(circuit: &Multiaddr) -> Multiaddr {
    circuit.iter().take_while(|p| *p != Protocol::P2pCircuit).collect()
}

/// Helps `asker`: reach the relay, dial the asker through it (next to our direct connection),
/// and send the nonce on that connection.
async fn help(node: &Node, asker: PeerId, circuit: Multiaddr, relay: PeerId, nonce: [u8; 16]) -> Answer {
    let work = async {
        if node.dial_direct(relay, vec![relay_addr(&circuit)]).await.is_err() {
            return Answer::Unreachable;
        }
        if node.dial_once(asker, vec![circuit], true).await.is_err() {
            return Answer::Refused;
        }
        let Some(connection) = relayed_by(node, asker, relay).await else { return Answer::Refused };
        let send = async {
            let mut stream = node.open_raw_on(asker, connection, PROTOCOL).await.map_err(std::io::Error::other)?;
            stream.write_all(&[NONCE]).await?;
            stream.write_all(&nonce).await?;
            stream.write_all(&vec![0u8; FILL]).await?;
            stream.close().await
        };
        match send.await {
            Ok(()) => Answer::Sent,
            Err(_) => Answer::Refused,
        }
    };
    rt::timeout(TIMEOUT * 2, work).await.unwrap_or(Answer::Refused)
}

/// A connection to `peer` that `relay` carries.
async fn relayed_by(node: &Node, peer: PeerId, relay: PeerId) -> Option<ConnectionId> {
    let (reply, rx) = oneshot::channel();
    node.command(crate::Command::Connections { peer, reply }).await.ok()?;
    rx.await.ok()?.into_iter().find(|(_, c)| c.kind == ConnectionKind::Relayed { relay }).map(|(id, _)| id)
}

/// Whether `relay` carries circuits to us: `Some(true)` if a helper's nonce came through it,
/// `Some(false)` if two helpers each reached it and nothing came (one lying helper can't sink a
/// relay; nor can one out of credit with it, which it refuses too), `None` without a verdict (no helpers, or they couldn't reach it). `circuit` is our
/// address through it; `helpers` are peers we're directly connected to, best first.
pub(crate) async fn test(node: &Node, pending: &Pending, relay: PeerId, circuit: Multiaddr, helpers: &[PeerId]) -> Option<bool> {
    let mut failed = 0;
    for helper in helpers.iter().filter(|h| **h != relay) {
        match ask(node, pending, *helper, relay, &circuit).await {
            Some(true) => return Some(true),
            Some(false) => failed += 1,
            None => {}
        }
        if failed >= 2 {
            return Some(false);
        }
    }
    None
}

/// One helper's try: `Some(true)` if its nonce came on a connection `relay` carries,
/// `Some(false)` if it says it reached the relay and nothing came, `None` otherwise.
async fn ask(node: &Node, pending: &Pending, helper: PeerId, relay: PeerId, circuit: &Multiaddr) -> Option<bool> {
    let nonce: [u8; 16] = {
        let mut n = [0u8; 16];
        n[..8].copy_from_slice(&crate::random_u64().to_be_bytes());
        n[8..].copy_from_slice(&crate::random_u64().to_be_bytes());
        n
    };
    let (tx, rx) = oneshot::channel();
    lock(pending).insert(nonce, tx);
    let outcome = async {
        let mut stream = node.open_raw_on(helper, node.connection_for(helper, crate::TorPolicy::Never).await.ok()??, PROTOCOL).await.ok()?;
        let addr = circuit.to_vec();
        let mut ask = vec![ASK];
        ask.extend((addr.len() as u16).to_be_bytes());
        ask.extend(addr);
        ask.extend(nonce);
        stream.write_all(&ask).await.ok()?;
        let mut answer = [0u8; 1];
        stream.read_exact(&mut answer).await.ok()?;
        match Answer::from_u8(answer[0]) {
            Answer::Sent | Answer::Refused => {}
            Answer::Unreachable | Answer::Declined => return None,
        }
        // Its nonce, if it came, came before its answer; give it a moment anyway.
        match rt::timeout(Duration::from_secs(2), rx).await {
            Ok(Ok((from, connection))) if from == helper => Some(carried_by(node, helper, connection, relay).await),
            _ => Some(false),
        }
    };
    let result = rt::timeout(TIMEOUT * 3, outcome).await.ok().flatten();
    lock(pending).remove(&nonce);
    result
}

/// Whether `connection` to `peer` is relayed by `relay`. A closed one (hole punching may already
/// have replaced it) got there through the relay too: we only ever hear of streams of connections
/// that were relayed or direct, and the helper sent on the relayed one.
async fn carried_by(node: &Node, peer: PeerId, connection: ConnectionId, relay: PeerId) -> bool {
    let (reply, rx) = oneshot::channel();
    if node.command(crate::Command::Connections { peer, reply }).await.is_err() {
        return false;
    }
    match rx.await.ok().and_then(|c| c.into_iter().find(|(id, _)| *id == connection)) {
        Some((_, info)) => info.kind == ConnectionKind::Relayed { relay },
        None => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn helpers_dial_only_circuits_to_the_asker() {
        let (relay, asker, other) = (PeerId::random(), PeerId::random(), PeerId::random());
        let circuit: Multiaddr = format!("/ip4/1.2.3.4/tcp/1/p2p/{relay}/p2p-circuit/p2p/{asker}").parse().unwrap();
        assert_eq!(circuit_relay(&circuit, asker), Some(relay));
        assert_eq!(circuit_relay(&circuit, other), None, "someone else's circuit");
        assert_eq!(relay_addr(&circuit).to_string(), format!("/ip4/1.2.3.4/tcp/1/p2p/{relay}"));
        let direct: Multiaddr = format!("/ip4/1.2.3.4/tcp/1/p2p/{asker}").parse().unwrap();
        assert_eq!(circuit_relay(&direct, asker), None, "not a circuit");
    }
}
