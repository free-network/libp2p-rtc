//! rtc-collector: takes libp2p-rtc nodes' lag reports on an onion service and shows them
//! (plans/lag-watching.md, PROTOCOL.md "Lag reports").
//!
//!   rtc-collector --state-dir DIR [--http-listen 127.0.0.1:7702] [--onion-port 7701] [--difficulty 22]
//!
//! The state dir holds `collector.db` (SQLite), Arti's state (`tor/`: the onion key, so the
//! address stays) and `onion-address`, the address nodes send to.

mod store;
mod web;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::Parser;
use futures::{AsyncRead, AsyncWrite};
use libp2p_rtc::probe::{self, Report, Verdict};

use store::{Insert, Store};

#[derive(Parser, Debug, Clone)]
#[command(name = "rtc-collector", version)]
struct Args {
    /// Database, Tor state and the onion address.
    #[arg(long, default_value = "collector-state")]
    state_dir: PathBuf,
    /// The dashboards and `/api/hourly`.
    #[arg(long, default_value = "127.0.0.1:7702")]
    http_listen: SocketAddr,
    /// The port reports come in on, on the onion address.
    #[arg(long, default_value_t = 7701)]
    onion_port: u16,
    /// Also take reports over plain TCP here (tests, private setups: senders' IPs show).
    #[arg(long)]
    tcp_listen: Option<SocketAddr>,
    /// No Tor at all: only `--tcp-listen` (tests).
    #[arg(long)]
    offline: bool,
    /// Extra Arti configuration (TOML), as rtc-node's `--tor-config`.
    #[arg(long)]
    tor_config: Option<PathBuf>,
    /// Leading zero bits a report's proof-of-work needs; nodes learn it from our answers.
    #[arg(long, default_value_t = 22)]
    difficulty: u8,
    /// Tests: roll the hourly figures up this often [default: 600].
    #[arg(long, hide = true, default_value_t = 600)]
    roll_up_secs: u64,
}

/// What every request shares.
pub struct App {
    store: Store,
    difficulty: u8,
    /// Refused reports by reason, since the start.
    refused: Mutex<BTreeMap<&'static str, u64>>,
    onion: Option<String>,
}

pub fn now_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

/// Largest number of probes one report may carry (four rounds of two, with room).
const MAX_PROBES: usize = 64;
/// How long a sender has to deliver its report.
const READ_TIMEOUT: Duration = Duration::from_secs(60);

/// Checks a report and stores it.
fn judge(app: &App, bytes: &[u8]) -> Verdict {
    let Ok(report) = Report::decode(bytes) else { return Verdict::Malformed };
    let relays_ok = report.probes.iter().all(|p| p.relay.as_deref().is_none_or(|r| r.parse::<libp2p_rtc::PeerId>().is_ok()));
    if report.v != Report::VERSION || report.probes.is_empty() || report.probes.len() > MAX_PROBES || report.version.len() > 40 || !relays_ok {
        return Verdict::Malformed;
    }
    let now_hour = (now_secs() / 3600) as u32;
    if report.hour + store::OPEN_HOURS - 1 < now_hour || report.hour > now_hour + 1 {
        return Verdict::OutOfTime;
    }
    if !report.is_sealed(app.difficulty) {
        return Verdict::TooWeak;
    }
    match app.store.insert(&report, &report.digest(), now_secs()) {
        Ok(Insert::Stored) => Verdict::Accepted,
        Ok(Insert::Duplicate) => Verdict::Duplicate,
        Err(e) => {
            tracing::error!(error = %e, "storing a report failed");
            Verdict::Malformed
        }
    }
}

async fn intake<S: AsyncRead + AsyncWrite + Unpin>(app: &App, mut stream: S) {
    let bytes = match tokio::time::timeout(READ_TIMEOUT, probe::read_report(&mut stream)).await {
        Ok(Ok(bytes)) => bytes,
        _ => return count(app, "unreadable"),
    };
    let verdict = judge(app, &bytes);
    if verdict != Verdict::Accepted {
        count(app, match verdict {
            Verdict::Malformed => "malformed",
            Verdict::TooWeak => "weak proof-of-work",
            Verdict::OutOfTime => "out of time",
            _ => "duplicate",
        });
    }
    let _ = probe::answer_report(&mut stream, verdict, app.difficulty).await;
}

fn count(app: &App, reason: &'static str) {
    *app.refused.lock().unwrap_or_else(|e| e.into_inner()).entry(reason).or_default() += 1;
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into())).init();
    let args = Args::parse();
    let roll_up = Duration::from_secs(args.roll_up_secs.max(1));
    std::fs::create_dir_all(&args.state_dir)?;
    let store = Store::open(&args.state_dir.join("collector.db"))?;

    let (tor, onion) = if args.offline {
        (None, None)
    } else {
        let mut config = libp2p_rtc::OnionConfig::in_dir(args.state_dir.join("tor"));
        config.config_file = args.tor_config.clone();
        let tor = libp2p_rtc::Tor::start(&config).await?;
        let (name, streams) = tor.serve("collector", args.onion_port)?;
        std::fs::write(args.state_dir.join("onion-address"), format!("{name}\n"))?;
        tracing::info!(onion = %name, port = args.onion_port, "taking reports; reachable once the descriptor is published");
        (Some((tor, streams)), Some(name))
    };
    let app = Arc::new(App { store, difficulty: args.difficulty, refused: Mutex::default(), onion });

    if let Some((_tor, mut streams)) = tor {
        let app = app.clone();
        tokio::spawn(async move {
            // `_tor` lives as long as this task: dropping the last handle stops the service.
            let _tor = _tor;
            while let Some(stream) = streams.recv().await {
                let app = app.clone();
                tokio::spawn(async move { intake(&app, stream).await });
            }
        });
    }
    if let Some(addr) = args.tcp_listen {
        let listener = tokio::net::TcpListener::bind(addr).await?;
        tracing::info!(%addr, "taking reports over TCP too");
        let app = app.clone();
        tokio::spawn(async move {
            use tokio_util::compat::TokioAsyncReadCompatExt;
            while let Ok((stream, _)) = listener.accept().await {
                let app = app.clone();
                tokio::spawn(async move { intake(&app, stream.compat()).await });
            }
        });
    }
    {
        let app = app.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(roll_up);
            loop {
                tick.tick().await;
                if let Err(e) = app.store.roll_up((now_secs() / 3600) as u32) {
                    tracing::error!(error = %e, "rolling up failed");
                }
            }
        });
    }

    let listener = tokio::net::TcpListener::bind(args.http_listen).await?;
    tracing::info!(addr = %args.http_listen, "dashboards");
    axum::serve(listener, web::router(app)).with_graceful_shutdown(async { let _ = tokio::signal::ctrl_c().await; }).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use libp2p_rtc::probe::{Nat, Path, Probe};

    fn app(dir: &std::path::Path) -> App {
        App { store: Store::open(&dir.join("c.db")).unwrap(), difficulty: 8, refused: Mutex::default(), onion: None }
    }

    fn report(hour: u32, rtt: f32, path: Path) -> Report {
        let probe = Probe {
            path: Some(path),
            relay: (path != Path::Direct).then(|| "12D3KooWSmjaPQihdewZJfqxdDP2GMBmgSZrWw3SVwX2yKdy7USt".into()),
            connect_ms: Some(500),
            rtt_median_ms: Some(rtt),
            rtt_p90_ms: Some(rtt * 1.5),
            loss: Some(0.0),
            throughput_kbps: Some(8000),
            error: None,
        };
        Report { v: 1, reporter: [rtt as u8; 16], hour, version: "abc1234".into(), nat: Nat::Cone, probes: vec![probe], pow: 0 }
    }

    #[test]
    fn reports_are_checked_stored_once_and_rolled_up() {
        let dir = tempfile::tempdir().unwrap();
        let app = app(dir.path());
        let hour = (now_secs() / 3600) as u32;
        let good = report(hour, 40.0, Path::Direct).seal(8);
        assert_eq!(judge(&app, &good.encode()), Verdict::Accepted);
        assert!(app.store.has_report(&good.digest()));
        assert_eq!(judge(&app, &good.encode()), Verdict::Duplicate);
        assert_eq!(judge(&app, b"{\"v\":1}"), Verdict::Malformed);
        assert_eq!(judge(&app, &report(hour - 60, 40.0, Path::Direct).seal(8).encode()), Verdict::OutOfTime);
        let weak = report(hour, 41.0, Path::Direct);
        let weak = (0..).map(|pow| Report { pow, ..weak.clone() }).find(|r| !r.is_sealed(8)).unwrap();
        assert_eq!(judge(&app, &weak.encode()), Verdict::TooWeak);
        let mut extra = serde_json::to_value(report(hour, 40.0, Path::Direct)).unwrap();
        extra["peer"] = "12D3KooW…".into();
        assert_eq!(judge(&app, &serde_json::to_vec(&extra).unwrap()), Verdict::Malformed);

        for (rtt, path) in [(60.0, Path::Relayed), (20.0, Path::Punched), (80.0, Path::Relayed)] {
            assert_eq!(judge(&app, &report(hour, rtt, path).seal(8).encode()), Verdict::Accepted);
        }
        app.store.roll_up(hour).unwrap();
        let all = app.store.hourly("all", hour).unwrap();
        assert_eq!((all.len(), all[0].probes, all[0].reporters, all[0].punched, all[0].relayed), (1, 4, 4, 1, 2));
        assert_eq!(all[0].rtt_med, Some(60.0));
        let paths: Vec<String> = app.store.hourly("path", hour).unwrap().into_iter().map(|h| h.key).collect();
        assert_eq!(paths, ["direct", "punched", "relayed"]);
        assert_eq!(app.store.hourly("relay", hour).unwrap()[0].probes, 3);
        // One build, four reporters: shown. (Fewer than three would hide it.)
        assert_eq!(app.store.hourly("version", hour).unwrap().len(), 1);
    }
}
