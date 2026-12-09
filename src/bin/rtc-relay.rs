//! A public relay for libp2p-rtc peers: carries circuits for peers behind NATs, metered by signed
//! byte receipts (peers repay by relaying for others or with proof-of-work), and answers AutoNAT
//! probes. Its identity and credit ledger live in the state directory, so its address is stable.
//!
//!   rtc-relay --state-dir /var/lib/libp2p-rtc-relay --external-ip 203.0.113.7 [--port 4001]
//!             [--max-circuit-bytes N] [--max-circuit-secs N] [--max-circuits N]
//!             [--max-circuits-per-peer N] [--max-reservations N] [--free-allowance N] [--pow-bytes-per-hash N]
//!
//! On start it writes its dialable addresses (`/ip4/…/udp/…/quic-v1/p2p/<id>`, TCP likewise) to
//! `<state-dir>/addrs`, one per line: that's what clients put in their relay settings.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use libp2p_rtc::metering::{Ledger, Terms};
use libp2p_rtc::{Config, Keypair, Multiaddr, Node, RelayLimits};

const LEDGER_SAVE_INTERVAL: Duration = Duration::from_secs(60);

type Fail = Box<dyn std::error::Error>;

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,libp2p_rtc=debug")),
        )
        .init();
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("rtc-relay: {e}");
            ExitCode::FAILURE
        }
    }
}

/// `--key value` pairs.
fn parse_flags() -> Result<HashMap<String, String>, Fail> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if !args.len().is_multiple_of(2) {
        return Err("expected --flag value pairs".into());
    }
    Ok(args.chunks(2).map(|kv| (kv[0].trim_start_matches("--").to_owned(), kv[1].clone())).collect())
}

fn parsed<T: std::str::FromStr>(flags: &HashMap<String, String>, key: &str, default: T) -> Result<T, Fail>
where
    T::Err: std::fmt::Display,
{
    match flags.get(key) {
        Some(v) => v.parse().map_err(|e| format!("--{key} {v}: {e}").into()),
        None => Ok(default),
    }
}

fn load_or_create_keypair(path: &Path) -> Result<Keypair, Fail> {
    match std::fs::read(path) {
        Ok(bytes) => Ok(Keypair::from_protobuf_encoding(&bytes)?),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let keypair = Keypair::generate_ed25519();
            std::fs::write(path, keypair.to_protobuf_encoding()?)?;
            tracing::info!(path = %path.display(), "created a new relay identity");
            Ok(keypair)
        }
        Err(e) => Err(format!("reading {}: {e}", path.display()).into()),
    }
}

fn load_ledger(path: &Path) -> Result<Ledger, Fail> {
    match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(|e| format!("{} is unreadable: {e}", path.display()).into()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Ledger::default()),
        Err(e) => Err(format!("reading {}: {e}", path.display()).into()),
    }
}

/// Write to a temporary file and rename, so a crash mid-write never leaves a truncated ledger.
fn save_ledger(path: &Path, node: &Node) {
    let tmp = path.with_extension("json.tmp");
    let result = serde_json::to_vec(&node.ledger())
        .map_err(|e| e.to_string())
        .and_then(|json| std::fs::write(&tmp, json).map_err(|e| e.to_string()))
        .and_then(|()| std::fs::rename(&tmp, path).map_err(|e| e.to_string()));
    if let Err(e) = result {
        tracing::error!(path = %path.display(), error = %e, "saving the ledger failed");
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

async fn run() -> Result<(), Fail> {
    let flags = parse_flags()?;
    let state_dir = PathBuf::from(flags.get("state-dir").ok_or("missing --state-dir")?);
    let external_ip: std::net::IpAddr = flags.get("external-ip").ok_or("missing --external-ip")?.parse()?;
    let port: u16 = parsed(&flags, "port", 4001)?;
    let defaults = RelayLimits::default();
    let default_terms = Terms::default();
    let limits = RelayLimits {
        max_circuit_bytes: parsed(&flags, "max-circuit-bytes", defaults.max_circuit_bytes)?,
        max_circuit_duration: Duration::from_secs(parsed(&flags, "max-circuit-secs", defaults.max_circuit_duration.as_secs())?),
        max_circuits: parsed(&flags, "max-circuits", defaults.max_circuits)?,
        max_circuits_per_peer: parsed(&flags, "max-circuits-per-peer", defaults.max_circuits_per_peer)?,
        max_reservations: parsed(&flags, "max-reservations", defaults.max_reservations)?,
        terms: Terms {
            free_allowance: parsed(&flags, "free-allowance", default_terms.free_allowance)?,
            pow_bytes_per_hash: parsed(&flags, "pow-bytes-per-hash", default_terms.pow_bytes_per_hash)?,
            ..default_terms
        },
        ..defaults
    };

    std::fs::create_dir_all(&state_dir)?;
    let ledger_path = state_dir.join("ledger.json");
    let mut config = Config::new(load_or_create_keypair(&state_dir.join("identity.key"))?);
    config.dns = false; // a relay never dials by name
    config.ledger = load_ledger(&ledger_path)?;
    config.listen = vec![
        format!("/ip4/0.0.0.0/udp/{port}/quic-v1").parse()?,
        format!("/ip4/0.0.0.0/tcp/{port}").parse()?,
        format!("/ip6/::/udp/{port}/quic-v1").parse()?,
        format!("/ip6/::/tcp/{port}").parse()?,
    ];
    let ip = match external_ip {
        std::net::IpAddr::V4(ip) => format!("/ip4/{ip}"),
        std::net::IpAddr::V6(ip) => format!("/ip6/{ip}"),
    };
    let external: Vec<Multiaddr> = vec![format!("{ip}/udp/{port}/quic-v1").parse()?, format!("{ip}/tcp/{port}").parse()?];
    config.external_addrs = external.clone();
    tracing::info!(?limits, "relaying");
    config.relay = Some(limits);

    let (node, mut events, _incoming) = Node::start(config).await?;
    let dialable: Vec<String> = external.iter().map(|a| format!("{a}/p2p/{}", node.peer_id())).collect();
    std::fs::write(state_dir.join("addrs"), dialable.join("\n") + "\n")?;
    for addr in &dialable {
        tracing::info!(%addr, "relay address");
    }

    let mut save = tokio::time::interval(LEDGER_SAVE_INTERVAL);
    save.tick().await;
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            Some(event) = events.recv() => tracing::debug!(?event),
            _ = save.tick() => save_ledger(&ledger_path, &node),
            _ = &mut shutdown => {
                save_ledger(&ledger_path, &node);
                tracing::info!("stopped");
                return Ok(());
            }
        }
    }
}
