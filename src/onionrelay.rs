//! Onion relay: a relay dials an onion address over Tor for a peer without Tor (a browser) and
//! pipes the bytes to a stream on that peer's connection to it. Noise runs end to end across the
//! pipe. The peer pays like for a relay circuit. See DESIGN.md, "Browsers", and PROTOCOL.md,
//! "Onion relay".

use std::time::Duration;

use serde::{Deserialize, Serialize};

pub const PROTOCOL: &str = "/libp2p-rtc/onion-relay/1";

/// What a relay allows; part of [`crate::RelayLimits`], and announced with it. Bytes and duration
/// per pipe are the circuit limits'.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OnionRelayLimits {
    pub max_pipes: usize,
    pub max_pipes_per_peer: usize,
    /// Tor dials in progress: an onion-service rendezvous takes seconds and holds circuits.
    pub max_pending_dials: usize,
    pub dial_timeout: Duration,
}

impl Default for OnionRelayLimits {
    fn default() -> Self {
        Self { max_pipes: 16, max_pipes_per_peer: 2, max_pending_dials: 8, dial_timeout: Duration::from_secs(60) }
    }
}
