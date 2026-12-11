//! Lag watching (plans/lag-watching.md): every [`PROBE_EVERY`] (jittered) the node probes
//! [`BUDDIES`] random peers it isn't connected to, keeps the results for the admin UI
//! (`probes.jsonl`, a week), and once an hour sends them to the collector as one anonymous
//! report over Tor (`reports.json` holds the unsent ones, two days at most).

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use libp2p_rtc::probe::{self, Failure, Nat, Probe, Report, Verdict};
use libp2p_rtc::{Node, Tor};
use serde::{Deserialize, Serialize};

/// The public collector (`rtc-collector` on the free-network prod host).
pub const DEFAULT_COLLECTOR: &str = "e63uc2h52tihsbnakqljpd7bzrdhhhtvoffjiiivv4jrgoswkgnzheyd.onion";
/// The collector's port on its onion address.
pub const COLLECTOR_PORT: u16 = 7701;
const PROBE_EVERY: Duration = Duration::from_secs(15 * 60);
/// The first probe waits this long (±50%) after the node starts, so it knows some peers.
const FIRST_PROBE: Duration = Duration::from_secs(3 * 60);
const BUDDIES: usize = 2;
const KEEP: Duration = Duration::from_secs(7 * 24 * 60 * 60);
const REPORT_KEEP_HOURS: u32 = 48;
/// Until the collector tells us otherwise.
const DIFFICULTY: u8 = 22;
const SEND_TIMEOUT: Duration = Duration::from_secs(120);

/// The build reports name: the commit CI built (`GITHUB_SHA`), or the crate version.
pub fn version() -> String {
    option_env!("GITHUB_SHA").map(|sha| sha[..7.min(sha.len())].to_owned()).unwrap_or_else(|| format!("v{}", env!("CARGO_PKG_VERSION")))
}

/// One probe, as kept locally.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Record {
    /// Unix seconds.
    pub at: u64,
    pub nat: Nat,
    pub probe: Probe,
}

/// What the admin UI shows, and the state the loop keeps between runs of the node.
pub struct Lag {
    pub records: Mutex<VecDeque<Record>>,
    dir: PathBuf,
}

impl Lag {
    pub fn load(state_dir: &Path) -> Self {
        let dir = state_dir.to_path_buf();
        let records = std::fs::read_to_string(dir.join("probes.jsonl"))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect();
        Lag { records: Mutex::new(records), dir }
    }

    fn add(&self, new: Vec<Record>) {
        let mut records = self.records.lock().unwrap_or_else(|e| e.into_inner());
        records.extend(new);
        let cutoff = now_secs().saturating_sub(KEEP.as_secs());
        while records.front().is_some_and(|r| r.at < cutoff) {
            records.pop_front();
        }
        let lines: String = records.iter().map(|r| serde_json::to_string(r).expect("records serialize") + "\n").collect();
        if let Err(e) = crate::settings::write_atomically(&self.dir.join("probes.jsonl"), lines.as_bytes()) {
            tracing::warn!(error = %e, "saving probes failed");
        }
    }

    fn outbox_path(&self) -> PathBuf {
        self.dir.join("reports.json")
    }

    fn outbox(&self) -> Vec<Report> {
        std::fs::read(self.outbox_path()).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or_default()
    }

    fn save_outbox(&self, reports: &[Report]) {
        let json = serde_json::to_vec(reports).expect("reports serialize");
        if let Err(e) = crate::settings::write_atomically(&self.outbox_path(), &json) {
            tracing::warn!(error = %e, "saving unsent lag reports failed");
        }
    }
}

fn now_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

fn random_u64() -> u64 {
    let mut bytes = [0u8; 8];
    getrandom::fill(&mut bytes).expect("OS randomness");
    u64::from_le_bytes(bytes)
}

/// `base`, ±50%.
fn jitter(base: Duration) -> Duration {
    base.mul_f64(0.5 + (random_u64() % 1000) as f64 / 1000.0)
}

/// Where reports go: `collector` (`….onion`, on [`COLLECTOR_PORT`], or `host:port` without Tor).
pub struct Reporting {
    pub tor: Tor,
    pub collector: String,
    /// Close a report once its probes are this old, besides at the end of their hour (tests).
    pub every: Option<Duration>,
    /// Until the collector names one.
    pub difficulty: Option<u8>,
}

/// Probes every `interval` (jittered) until aborted; reports too if `reporting` is set.
pub fn spawn(node: Node, lag: std::sync::Arc<Lag>, interval: Option<Duration>, reporting: Option<Reporting>) -> tokio::task::JoinHandle<()> {
    let interval = interval.unwrap_or(PROBE_EVERY);
    tokio::spawn(async move {
        // A new reporter id every UTC day, and every run: reports can't be linked beyond that.
        let mut reporter: (u64, [u8; 16]) = (now_secs() / 86_400, rand_id());
        let mut difficulty = reporting.as_ref().and_then(|r| r.difficulty).unwrap_or(DIFFICULTY);
        // This hour's probes, sent once the hour is over.
        let mut hour: Vec<Record> = Vec::new();
        tokio::time::sleep(jitter(FIRST_PROBE.min(interval))).await;
        loop {
            let records = probe_buddies(&node).await;
            lag.add(records.clone());
            if let Some(reporting) = &reporting {
                let current = (now_secs() / 3600) as u32;
                let aged = |r: &Record| reporting.every.is_some_and(|every| now_secs().saturating_sub(r.at) >= every.as_secs());
                if hour.first().is_some_and(|r| (r.at / 3600) as u32 != current || aged(r)) {
                    let day = now_secs() / 86_400;
                    if reporter.0 != day {
                        reporter = (day, rand_id());
                    }
                    let finished = std::mem::take(&mut hour);
                    if let Some(report) = report_of(&finished, reporter.1) {
                        let sealed = tokio::task::spawn_blocking(move || report.seal(difficulty)).await.expect("sealing doesn't panic");
                        let mut outbox = lag.outbox();
                        outbox.push(sealed);
                        lag.save_outbox(&outbox);
                    }
                }
                hour.extend(records.into_iter().filter(|r| r.probe.error != Some(Failure::Unsupported)));
                send_outbox(&lag, reporting, &mut difficulty).await;
            }
            tokio::time::sleep(jitter(interval)).await;
        }
    })
}

fn rand_id() -> [u8; 16] {
    let mut id = [0u8; 16];
    getrandom::fill(&mut id).expect("OS randomness");
    id
}

/// Probes [`BUDDIES`] random peers we aren't connected to.
async fn probe_buddies(node: &Node) -> Vec<Record> {
    let (mut targets, nat) = match node.probe_targets().await {
        Ok(found) => found,
        Err(e) => {
            tracing::debug!(error = %e, "no probe targets");
            return Vec::new();
        }
    };
    let mut records = Vec::new();
    for _ in 0..BUDDIES.min(targets.len()) {
        let (peer, addrs) = targets.swap_remove((random_u64() % targets.len() as u64) as usize);
        let probe = node.probe(peer, addrs).await;
        tracing::debug!(%peer, ?probe, "probed");
        records.push(Record { at: now_secs(), nat, probe });
    }
    records
}

/// One hour's probes as a report (unsealed), or `None` if there's nothing to say.
fn report_of(records: &[Record], reporter: [u8; 16]) -> Option<Report> {
    let first = records.first()?;
    Some(Report {
        v: Report::VERSION,
        reporter,
        hour: (first.at / 3600) as u32,
        version: version(),
        nat: records.last().map_or(Nat::Unknown, |r| r.nat),
        probes: records.iter().map(|r| r.probe.clone()).collect(),
        pow: 0,
    })
}

/// Sends what's in the outbox, dropping reports the collector took, refused for good, or that
/// are too old to be taken; reseals the ones whose work it found too weak.
async fn send_outbox(lag: &Lag, reporting: &Reporting, difficulty: &mut u8) {
    let current = (now_secs() / 3600) as u32;
    let mut outbox: Vec<Report> = lag.outbox().into_iter().filter(|r| r.hour + REPORT_KEEP_HOURS > current).collect();
    let mut keep = Vec::new();
    for report in outbox.drain(..) {
        // A circuit of its own per report: they can't be linked on the Tor network either.
        let sent = tokio::time::timeout(SEND_TIMEOUT, async {
            if reporting.collector.ends_with(".onion") {
                let mut stream = reporting.tor.isolated().connect(&reporting.collector, COLLECTOR_PORT).await?;
                probe::send_report(&mut stream, &report).await
            } else {
                use tokio_util::compat::TokioAsyncReadCompatExt;
                let mut stream = tokio::net::TcpStream::connect(&reporting.collector).await?.compat();
                probe::send_report(&mut stream, &report).await
            }
        })
        .await;
        match sent {
            Ok(Ok((verdict, wanted))) => {
                *difficulty = wanted;
                match verdict {
                    Verdict::TooWeak => {
                        let wanted = *difficulty;
                        keep.push(tokio::task::spawn_blocking(move || report.seal(wanted)).await.expect("sealing doesn't panic"));
                    }
                    Verdict::Accepted | Verdict::Duplicate => tracing::debug!(hour = report.hour, "lag report sent"),
                    refused => tracing::warn!(?refused, hour = report.hour, "the collector refused a lag report"),
                }
            }
            Ok(Err(e)) => {
                tracing::debug!(error = %e, "sending a lag report failed; trying again later");
                keep.push(report);
            }
            Err(_) => {
                tracing::debug!("sending a lag report timed out; trying again later");
                keep.push(report);
            }
        }
    }
    lag.save_outbox(&keep);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_hold_an_hour_and_no_identities() {
        let probe = Probe { path: None, relay: None, connect_ms: None, rtt_median_ms: None, rtt_p90_ms: None, loss: None, throughput_kbps: None, error: Some(Failure::Unreachable) };
        let records = vec![Record { at: 3600 * 10 + 5, nat: Nat::Cone, probe: probe.clone() }, Record { at: 3600 * 10 + 900, nat: Nat::Public, probe }];
        let report = report_of(&records, [1; 16]).unwrap();
        assert_eq!((report.hour, report.nat, report.probes.len()), (10, Nat::Public, 2));
        assert!(report_of(&[], [1; 16]).is_none());
    }
}
