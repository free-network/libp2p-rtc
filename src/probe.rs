//! Lag probes (plans/lag-watching.md): a node measures how it reaches a random peer, the
//! "buddy": connect time, path, round trips and a small burst, on `/libp2p-rtc/probe/1`.
//! Every node but an onion-only one answers. [`Report`] is what goes to the collector, anonymous
//! and sealed with proof-of-work.
//!
//! Wire, on a raw stream: the prober sends `u32 count` (at most [`PINGS`]), then `count` pings of
//! `u64 seq, u64 µs`, each echoed as it arrives; then `u32 len` (at most [`BURST`]) and `len`
//! bytes, answered with `u32 len` once read. Integers are big-endian.

use std::collections::HashMap;
use std::time::Duration;

use futures::{AsyncReadExt, AsyncWriteExt};
use libp2p::{Multiaddr, PeerId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{rt, ConnectionKind, Node};

/// Peers with the addresses to dial them on.
pub type Targets = Vec<(PeerId, Vec<Multiaddr>)>;

pub const PROTOCOL: &str = "/libp2p-rtc/probe/1";
pub const PINGS: u32 = 32;
pub const BURST: u32 = 256 * 1024;
/// A ping without an echo by then counts as lost.
const ECHO_TIMEOUT: Duration = Duration::from_secs(5);
/// Dialling a buddy gives up after this long.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a relayed probe waits for hole punching before measuring: a punch closes the relayed
/// connection, and the probe's stream with it.
const PUNCH_WAIT: Duration = Duration::from_secs(5);
/// One probe per peer this often, on the buddy side; more is reset.
const PER_PEER: Duration = Duration::from_secs(10 * 60);

/// How a probe reached its buddy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Path {
    Direct,
    Relayed,
    /// Started relayed, and hole punching found a direct path during the probe.
    Punched,
    Tor,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Failure {
    /// The dial failed.
    Unreachable,
    /// Connected, but the buddy didn't take the probe (rate limit, or it's busy).
    Refused,
    /// The buddy doesn't speak the probe protocol (an older node): not a measurement.
    Unsupported,
    Timeout,
    /// The stream broke during the probe.
    Reset,
}

/// Our side of the NAT, as far as the node can tell.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Nat {
    /// A confirmed public address.
    Public,
    /// Hole punching has worked.
    Cone,
    /// Hole punching has only failed.
    Symmetric,
    Unknown,
}

/// One probe's result. Names nobody but the relay (public infrastructure) it went through.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Probe {
    pub path: Option<Path>,
    /// The relay that carried the connection, for `relayed` and `punched`.
    pub relay: Option<String>,
    pub connect_ms: Option<u32>,
    pub rtt_median_ms: Option<f32>,
    pub rtt_p90_ms: Option<f32>,
    /// The share of pings without an echo.
    pub loss: Option<f32>,
    pub throughput_kbps: Option<u32>,
    pub error: Option<Failure>,
}

impl Probe {
    fn failed(error: Failure) -> Self {
        Probe { path: None, relay: None, connect_ms: None, rtt_median_ms: None, rtt_p90_ms: None, loss: None, throughput_kbps: None, error: Some(error) }
    }
}

impl Node {
    /// Probes `peer`: dials it on `addrs` (we shouldn't be connected yet, so connecting is
    /// measured too), then pings and a burst. Failures are results.
    pub async fn probe(&self, peer: PeerId, addrs: Vec<Multiaddr>) -> Probe {
        let start = rt::Instant::now();
        match rt::timeout(CONNECT_TIMEOUT, self.dial(peer, addrs)).await {
            Err(_) => return Probe::failed(Failure::Timeout),
            Ok(Err(_)) => return Probe::failed(Failure::Unreachable),
            Ok(Ok(())) => {}
        }
        let connect_ms = start.elapsed().as_millis() as u32;
        let first = self.path_to(peer).await;
        let direct = || async { matches!(self.path_to(peer).await, Some((Path::Direct, _))) };
        if matches!(first, Some((Path::Relayed, _))) {
            let waited = rt::Instant::now();
            while waited.elapsed() < PUNCH_WAIT && !direct().await {
                rt::sleep(Duration::from_millis(200)).await;
            }
        }
        let mut result = rt::timeout(CONNECT_TIMEOUT, self.measure(peer)).await;
        // A punch that came later still cut the stream: once more, on the direct path.
        if matches!(result, Ok(Err(Failure::Reset))) && matches!(first, Some((Path::Relayed, _))) && direct().await {
            result = rt::timeout(CONNECT_TIMEOUT, self.measure(peer)).await;
        }
        let mut probe = match result {
            Err(_) => Probe::failed(Failure::Timeout),
            Ok(Err(failure)) => Probe::failed(failure),
            Ok(Ok(probe)) => probe,
        };
        probe.connect_ms = Some(connect_ms);
        if let Some((path, relay)) = first {
            let punched = path == Path::Relayed && direct().await;
            probe.path = Some(if punched { Path::Punched } else { path });
            probe.relay = relay.map(|r| r.to_string());
        }
        probe
    }

    /// The best connection to `peer` now: direct over Tor over relayed.
    async fn path_to(&self, peer: PeerId) -> Option<(Path, Option<PeerId>)> {
        let (reply, rx) = tokio::sync::oneshot::channel();
        self.command(crate::Command::Connections { peer, reply }).await.ok()?;
        let connections = rx.await.ok()?;
        let paths = connections.iter().map(|(_, c)| match c.kind {
            ConnectionKind::Direct => (0, Path::Direct, None),
            ConnectionKind::Tor => (1, Path::Tor, None),
            ConnectionKind::Relayed { relay } => (2, Path::Relayed, Some(relay)),
        });
        paths.min_by_key(|(rank, ..)| *rank).map(|(_, path, relay)| (path, relay))
    }

    async fn measure(&self, peer: PeerId) -> Result<Probe, Failure> {
        let mut stream = self.open_raw(peer, PROTOCOL).await.map_err(|e| {
            if e.to_string().contains("not supported") || e.to_string().contains("Unsupported") { Failure::Unsupported } else { Failure::Refused }
        })?;
        let reset = |_| Failure::Reset;
        // A buddy that won't take the probe (see `serve`) drops the stream before the first echo.
        stream.write_all(&PINGS.to_be_bytes()).await.map_err(|_| Failure::Refused)?;
        let mut rtts = Vec::new();
        let began = rt::Instant::now();
        for seq in 0..u64::from(PINGS) {
            let sent = rt::Instant::now();
            let mut ping = [0u8; 16];
            ping[..8].copy_from_slice(&seq.to_be_bytes());
            ping[8..].copy_from_slice(&(began.elapsed().as_micros() as u64).to_be_bytes());
            let broke = |_| if rtts.is_empty() { Failure::Refused } else { Failure::Reset };
            stream.write_all(&ping).await.map_err(broke)?;
            // Echoes of pings we gave up on can still come: skip them.
            let echo = async {
                let mut echo = [0u8; 16];
                loop {
                    stream.read_exact(&mut echo).await?;
                    if u64::from_be_bytes(echo[..8].try_into().unwrap()) == seq {
                        return Ok::<_, std::io::Error>(());
                    }
                }
            };
            match rt::timeout(ECHO_TIMEOUT, echo).await {
                Ok(Ok(())) => rtts.push(sent.elapsed().as_secs_f32() * 1000.0),
                Ok(Err(_)) => return Err(if rtts.is_empty() { Failure::Refused } else { Failure::Reset }),
                Err(_) => {}
            }
        }
        if rtts.is_empty() {
            return Err(Failure::Timeout);
        }
        let loss = 1.0 - rtts.len() as f32 / PINGS as f32;
        rtts.sort_by(f32::total_cmp);
        let at = |q: f32| rtts[((rtts.len() - 1) as f32 * q).round() as usize];

        let burst = vec![0u8; BURST as usize];
        let sent = rt::Instant::now();
        stream.write_all(&BURST.to_be_bytes()).await.map_err(reset)?;
        stream.write_all(&burst).await.map_err(reset)?;
        let mut ack = [0u8; 4];
        stream.read_exact(&mut ack).await.map_err(reset)?;
        let secs = sent.elapsed().as_secs_f64().max(0.001);
        let _ = stream.close().await;
        Ok(Probe {
            path: None,
            relay: None,
            connect_ms: None,
            rtt_median_ms: Some(at(0.5)),
            rtt_p90_ms: Some(at(0.9)),
            loss: Some(loss),
            throughput_kbps: Some((f64::from(BURST) * 8.0 / 1000.0 / secs) as u32),
            error: None,
        })
    }

    /// Peers to probe: known ones we aren't connected to, with their addresses; and our NAT.
    pub async fn probe_targets(&self) -> crate::Result<(Targets, Nat)> {
        let (reply, rx) = tokio::sync::oneshot::channel();
        self.command(crate::Command::ProbeTargets { reply }).await?;
        rx.await.map_err(|_| crate::Error::Shutdown)
    }
}

/// Answers probes until the node is gone, one per peer per [`PER_PEER`].
pub(crate) fn serve(node: &Node) -> crate::Result<()> {
    // Ends once the node is gone (with it, the sender of `incoming`).
    let mut incoming = node.accept_raw(PROTOCOL)?;
    rt::spawn(async move {
        let mut last: HashMap<PeerId, rt::Instant> = HashMap::new();
        while let Some(stream) = incoming.next().await {
            let peer = stream.peer();
            let now = rt::Instant::now();
            last.retain(|_, at| now.duration_since(*at) < PER_PEER);
            if last.contains_key(&peer) {
                continue; // dropping the stream resets it
            }
            last.insert(peer, now);
            rt::spawn(async move {
                if let Err(e) = rt::timeout(CONNECT_TIMEOUT * 2, answer(stream)).await.unwrap_or(Err(std::io::ErrorKind::TimedOut.into())) {
                    tracing::debug!(%peer, error = %e, "answering a probe failed");
                }
            });
        }
    });
    Ok(())
}

async fn answer(mut stream: crate::RawStream) -> std::io::Result<()> {
    let too_much = || std::io::Error::other("probe asks for too much");
    let mut word = [0u8; 4];
    stream.read_exact(&mut word).await?;
    let count = u32::from_be_bytes(word);
    if count > PINGS {
        return Err(too_much());
    }
    let mut ping = [0u8; 16];
    for _ in 0..count {
        stream.read_exact(&mut ping).await?;
        stream.write_all(&ping).await?;
    }
    stream.read_exact(&mut word).await?;
    let len = u32::from_be_bytes(word);
    if len > BURST {
        return Err(too_much());
    }
    let mut left = len as usize;
    let mut buf = vec![0u8; 16 * 1024];
    while left > 0 {
        let chunk = left.min(buf.len());
        let n = stream.read(&mut buf[..chunk]).await?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        left -= n;
    }
    stream.write_all(&len.to_be_bytes()).await?;
    stream.close().await
}

/// What a node sends the collector once an hour: no peer ids, no addresses, times by the hour.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Report {
    pub v: u8,
    /// Random; a new one every UTC day and every restart.
    pub reporter: [u8; 16],
    /// Hours since the Unix epoch.
    pub hour: u32,
    /// The reporting node's build.
    pub version: String,
    pub nat: Nat,
    pub probes: Vec<Probe>,
    /// Proof-of-work over the rest: see [`Report::digest`].
    pub pow: u64,
}

impl Report {
    pub const VERSION: u8 = 1;
    /// Largest encoded report the collector reads.
    pub const MAX_SIZE: usize = 64 * 1024;

    /// SHA-256 of the report (with `pow`): it must start with `difficulty` zero bits.
    pub fn digest(&self) -> [u8; 32] {
        Sha256::digest(self.encode()).into()
    }

    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("reports serialize")
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(bytes)
    }

    pub fn is_sealed(&self, difficulty: u8) -> bool {
        crate::metering::leading_zero_bits(&self.digest()) >= u32::from(difficulty)
    }

    /// Finds a `pow` meeting `difficulty`: about 2^difficulty hashes, so run it off the runtime.
    pub fn seal(mut self, difficulty: u8) -> Self {
        self.pow = 0;
        while !self.is_sealed(difficulty) {
            self.pow += 1;
        }
        self
    }
}

/// The collector's answer to a report: a status byte, then `u8` the difficulty it requires now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Accepted = 0,
    Malformed = 1,
    /// The proof-of-work is below the difficulty the collector requires.
    TooWeak = 2,
    /// Older than the collector keeps, or from the future.
    OutOfTime = 3,
    Duplicate = 4,
}

impl Verdict {
    fn from_byte(byte: u8) -> std::io::Result<Self> {
        Ok(match byte {
            0 => Self::Accepted,
            1 => Self::Malformed,
            2 => Self::TooWeak,
            3 => Self::OutOfTime,
            4 => Self::Duplicate,
            _ => return Err(std::io::Error::other(format!("unknown verdict {byte}"))),
        })
    }
}

/// Sends a sealed report: `u32` length and the encoded report. Returns the collector's verdict
/// and the difficulty it requires.
pub async fn send_report<S: futures::AsyncRead + futures::AsyncWrite + Unpin>(stream: &mut S, report: &Report) -> std::io::Result<(Verdict, u8)> {
    let bytes = report.encode();
    stream.write_all(&(bytes.len() as u32).to_be_bytes()).await?;
    stream.write_all(&bytes).await?;
    stream.flush().await?;
    let mut answer = [0u8; 2];
    stream.read_exact(&mut answer).await?;
    Ok((Verdict::from_byte(answer[0])?, answer[1]))
}

/// The collector's side: reads one encoded report (at most [`Report::MAX_SIZE`]).
pub async fn read_report<S: futures::AsyncRead + Unpin>(stream: &mut S) -> std::io::Result<Vec<u8>> {
    let mut len = [0u8; 4];
    stream.read_exact(&mut len).await?;
    let len = u32::from_be_bytes(len) as usize;
    if len > Report::MAX_SIZE {
        return Err(std::io::Error::other("report too large"));
    }
    let mut bytes = vec![0u8; len];
    stream.read_exact(&mut bytes).await?;
    Ok(bytes)
}

/// The collector's side: answers with `verdict` and the difficulty it requires.
pub async fn answer_report<S: futures::AsyncWrite + Unpin>(stream: &mut S, verdict: Verdict, difficulty: u8) -> std::io::Result<()> {
    stream.write_all(&[verdict as u8, difficulty]).await?;
    stream.flush().await?;
    stream.close().await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report() -> Report {
        let probe = Probe {
            path: Some(Path::Punched),
            relay: Some("12D3KooWSmjaPQihdewZJfqxdDP2GMBmgSZrWw3SVwX2yKdy7USt".into()),
            connect_ms: Some(812),
            rtt_median_ms: Some(31.5),
            rtt_p90_ms: Some(40.0),
            loss: Some(0.0),
            throughput_kbps: Some(9000),
            error: None,
        };
        Report { v: 1, reporter: [7; 16], hour: 498_000, version: "abc1234".into(), nat: Nat::Cone, probes: vec![probe, Probe::failed(Failure::Unreachable)], pow: 0 }
    }

    #[test]
    fn reports_round_trip_and_seal() {
        let sealed = report().seal(16);
        let back = Report::decode(&sealed.encode()).unwrap();
        assert_eq!(back, sealed);
        assert!(back.is_sealed(16));
        // Changing anything voids the work (but for a 1 in 65536 chance).
        let mut tampered = back;
        tampered.hour += 1;
        assert!(!tampered.is_sealed(16));
    }

    #[test]
    fn reports_with_extra_fields_are_refused() {
        let mut value = serde_json::to_value(report()).unwrap();
        value["peer"] = "12D3KooW…".into();
        assert!(Report::decode(&serde_json::to_vec(&value).unwrap()).is_err());
        let mut value = serde_json::to_value(report()).unwrap();
        value["probes"][0]["addr"] = "/ip4/1.2.3.4".into();
        assert!(Report::decode(&serde_json::to_vec(&value).unwrap()).is_err());
    }
}
