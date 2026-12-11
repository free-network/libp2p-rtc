//! rtc-node: a standalone libp2p-rtc node that apps drive over a WebSocket (PROTOCOL.md), with an
//! admin API on the same port. With `--is-relay` it also relays for other peers.
//!
//!   rtc-node [--state-dir DIR] [--ws-listen 127.0.0.1:7700] [--is-relay --port 4001 --external-ip IP] …
//!
//! Every option is also a key in `<state-dir>/config.json`; flags override the file. `rtc-node
//! --help` lists them. The state dir holds `identity.key`, `ledger.json`, `relays.json`,
//! `peers.json` (peers we were connected to), and for nodes with public addresses `addrs`: their
//! dialable addresses, one per line.

mod admin;
mod session;
mod report;
mod settings;
mod update;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch};
use axum::Router;
use clap::Parser;
use libp2p_rtc::{Keypair, Node, MAX_MESSAGE};
use serde_json::json;
use tokio::sync::{broadcast, mpsc, watch};

use settings::Settings;

pub type Fail = Box<dyn std::error::Error + Send + Sync>;

const SAVE_INTERVAL: Duration = Duration::from_secs(60);
const ADDRESS_POLL: Duration = Duration::from_secs(5);

/// What every request handler and session shares while one node runs.
pub struct App {
    pub node: Node,
    /// Flags and file merged: what this run uses.
    pub settings: Settings,
    pub cli: Settings,
    pub config_path: PathBuf,
    /// Node events and address changes, as JSON for sessions.
    pub events: broadcast::Sender<Arc<str>>,
    /// Our current hint; renewed when our addresses change.
    pub hint: watch::Receiver<String>,
    /// Flips to true when the node stops or restarts; sessions close then.
    pub stop: watch::Receiver<bool>,
    pub restart: mpsc::UnboundedSender<()>,
    pub sessions: AtomicUsize,
    /// The running Tor client; v2 sessions' onion-only nodes use isolated copies of it.
    pub tor: libp2p_rtc::Tor,
    /// Arti's directories (`<state-dir>/tor`).
    pub tor_dir: PathBuf,
}

fn main() -> ExitCode {
    let cli = Settings::parse();
    // Before the runtime, so its threads report to this client (Sentry's docs).
    let _reports = report::init(&cli);
    // Before any update: once replaced, Linux reports the running binary as "… (deleted)".
    let exe = std::env::current_exe();
    let recover = cli.command.is_none() && settings::effective_or_flags(&cli).auto_update.unwrap_or(true);
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("a tokio runtime");
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runtime.block_on(async {
            match cli.command {
                Some(settings::Command::Update) => update_now().await,
                None => run(cli).await,
            }
        })
    }))
    // The panic hook printed it, and Sentry has it.
    .unwrap_or_else(|_| Err("panicked".into()));
    let Err(e) = result else { return ExitCode::SUCCESS };
    eprintln!("rtc-node: {e}");
    sentry::capture_message(&format!("rtc-node: {e}"), sentry::Level::Error);
    if let (true, Ok(exe)) = (recover, &exe) {
        runtime.block_on(update_after_crash(exe));
    }
    ExitCode::FAILURE
}

/// A crash may be fixed in the nightly release: if there's a newer one, restart into it. Once we
/// run the latest, a crash just exits, so a release that crashes too can't loop.
async fn update_after_crash(exe: &Path) {
    if update::ASSET.is_none() {
        return;
    }
    tracing::info!("crashed: checking for a newer nightly release");
    let outcome = update::update(exe).await;
    // The hourly check may have replaced the binary already, then found nothing left to do.
    if update::replaced() {
        tracing::info!("restarting into the newer nightly release");
        if let Some(client) = sentry::Hub::current().client() {
            client.flush(Some(Duration::from_secs(2)));
        }
        tracing::error!(error = %update::restart(exe), "restarting the new binary failed");
        return;
    }
    match outcome {
        Ok(_) => tracing::info!("already the nightly release"),
        Err(e) => tracing::warn!(error = %e, "updating after the crash failed"),
    }
}

async fn update_now() -> Result<(), Fail> {
    if update::update(&std::env::current_exe()?).await? {
        println!("updated to the nightly release");
    } else {
        println!("already the nightly release");
    }
    Ok(())
}

async fn run(cli: Settings) -> Result<(), Fail> {
    // Before any update: once replaced, Linux reports the running binary as "… (deleted)".
    let exe = std::env::current_exe()?;
    let (terminate_tx, terminate) = watch::channel(false);
    let (updated_tx, mut updated) = watch::channel(false);
    {
        let terminate_tx = terminate_tx.clone();
        tokio::spawn(async move {
            shutdown_signal().await;
            let _ = terminate_tx.send(true);
        });
    }
    let mut auto_update = None;
    let mut tor = None;
    loop {
        let config_path = settings::config_path(&cli);
        let file = settings::load_file(&config_path)?;
        let effective = settings::merge(&file, &cli);
        if auto_update.is_none() && effective.auto_update.unwrap_or(true) {
            auto_update = Some(spawn_auto_update(exe.clone(), updated_tx.clone(), terminate_tx.clone()));
        }
        serve(cli.clone(), effective, config_path, terminate.clone(), &mut tor).await?;
        if *updated.borrow_and_update() {
            tracing::info!("restarting the new binary");
            return Err(update::restart(&exe));
        }
        if *terminate.borrow() {
            tracing::info!("stopped");
            return Ok(());
        }
        tracing::info!("restarting with the new config");
    }
}

/// Until no channel is open, so a restart drops no call; at most [`update::RESTART_WITHIN`].
async fn wait_for_idle() {
    let open = || session::OPEN_CHANNELS.load(std::sync::atomic::Ordering::Relaxed);
    if open() == 0 {
        return;
    }
    tracing::info!(channels = open(), "auto-update: restarting once no channel is open");
    let idle = async {
        while open() > 0 {
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    };
    if tokio::time::timeout(update::RESTART_WITHIN, idle).await.is_err() {
        tracing::info!(channels = open(), "auto-update: still busy after a day, restarting anyway");
    }
}

/// Checks for a new nightly hourly. Once it has replaced our binary and no channel is open, stops
/// the node, which `run` then starts again from the new binary.
fn spawn_auto_update(exe: PathBuf, updated: watch::Sender<bool>, terminate: watch::Sender<bool>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        if update::ASSET.is_none() {
            tracing::debug!("not a release build: auto-update off");
            return;
        }
        let mut check = tokio::time::interval(update::CHECK_EVERY);
        loop {
            check.tick().await;
            match update::update(&exe).await {
                Ok(false) => tracing::debug!("auto-update: already the nightly release"),
                Ok(true) => {
                    tracing::info!("auto-update: replaced the binary with the nightly release");
                    wait_for_idle().await;
                    updated.send_replace(true);
                    terminate.send_replace(true);
                    return;
                }
                Err(e) => tracing::warn!(error = %e, "auto-update failed"),
            }
        }
    })
}

/// The running Tor client, and the state dir and config file it was started with.
type TorCache = Option<((PathBuf, Option<PathBuf>), libp2p_rtc::Tor)>;

/// Runs one node until shutdown or an admin restart. `tor` outlives restarts: Arti locks its
/// state dir, so a second client on it in the same process would fail.
async fn serve(
    cli: Settings,
    effective: Settings,
    config_path: PathBuf,
    mut terminate: watch::Receiver<bool>,
    tor: &mut TorCache,
) -> Result<(), Fail> {
    let state_dir = effective.state_dir.clone().unwrap_or_else(|| settings::state_dir(&cli));
    std::fs::create_dir_all(&state_dir)?;
    let mut config = effective.node_config(load_or_create_keypair(&state_dir.join("identity.key"))?)?;
    let key = (config.onion.state_dir.clone(), config.onion.config_file.clone());
    let running = match tor.take() {
        Some((started_with, running)) if started_with == key => running,
        _ => libp2p_rtc::Tor::start(&config.onion).await.map_err(|e| format!("Tor: {e}"))?,
    };
    config.onion.tor = Some(running.clone());
    let tor_dir = config.onion.state_dir.parent().map(Path::to_path_buf).unwrap_or_else(|| state_dir.join("tor"));
    *tor = Some((key, running.clone()));
    config.ledger = load_json(&state_dir.join("ledger.json"))?;
    config.peers = load_json(&state_dir.join("peers.json"))?;
    if let Some(auto_relay) = &mut config.auto_relay {
        auto_relay.book = load_json(&state_dir.join("relays.json"))?;
    }
    if let Some(limits) = &config.relay {
        let when = if config.relay_only_when_reachable { "once publicly reachable" } else { "now" };
        tracing::info!(?limits, "relaying for other peers {when}");
    }
    let (node, mut node_events) = Node::start(config).await?;
    tracing::info!(peer_id = %node.peer_id(), "node started");

    // For operators: the addresses clients put in their relay settings.
    let external = effective.external_addrs()?;
    if !external.is_empty() {
        let dialable: Vec<String> = external.iter().map(|a| format!("{a}/p2p/{}", node.peer_id())).collect();
        for addr in &dialable {
            tracing::info!(%addr, "public address");
        }
        settings::write_atomically(&state_dir.join("addrs"), (dialable.join("\n") + "\n").as_bytes())?;
    }

    let (events, _) = broadcast::channel(256);
    let (hint_tx, hint) = watch::channel(node.hint().await?);
    let (stop_tx, stop) = watch::channel(false);
    let (restart, mut restart_rx) = mpsc::unbounded_channel();
    let app = Arc::new(App {
        node: node.clone(),
        settings: effective.clone(),
        cli,
        config_path,
        events: events.clone(),
        hint,
        stop,
        restart,
        sessions: AtomicUsize::new(0),
        tor: running,
        tor_dir,
    });

    // Node events go to every session; any of them may change our addresses, and so our hint.
    let pump = {
        let (node, events) = (node.clone(), events.clone());
        let mut addrs = strings(&node.addresses().await?);
        tokio::spawn(async move {
            let mut poll = tokio::time::interval(ADDRESS_POLL);
            loop {
                tokio::select! {
                    event = node_events.recv() => match event {
                        Some(event) => {
                            tracing::debug!(?event);
                            let _ = events.send(json!({ "ev": "node", "event": event }).to_string().into());
                        }
                        None => return,
                    },
                    _ = poll.tick() => {}
                }
                if let Ok(current) = node.addresses().await.map(|a| strings(&a))
                    && addrs != current
                    && let Ok(hint) = node.hint().await
                {
                    addrs = current;
                    // Sessions watch it and send each app the hint of the identity it uses.
                    hint_tx.send_replace(hint);
                }
            }
        })
    };
    let saver = {
        let (node, state_dir) = (node.clone(), state_dir.clone());
        tokio::spawn(async move {
            let mut save = tokio::time::interval(SAVE_INTERVAL);
            save.tick().await;
            loop {
                save.tick().await;
                persist(&node, &state_dir);
            }
        })
    };

    let router = Router::new()
        .route("/v1", get(websocket_v1))
        .route("/v2", get(websocket_v2))
        .route("/", get(admin::ui))
        .route("/admin", get(admin::show))
        .route("/admin/graph", get(admin::graph))
        .route("/admin/graph.svg", get(admin::graph_svg))
        .route("/admin/config", patch(admin::change))
        .with_state(app.clone());
    let listener = tokio::net::TcpListener::bind(effective.ws_listen()).await.map_err(|e| format!("{}: {e}", effective.ws_listen()))?;
    tracing::info!(addr = %listener.local_addr()?, "WebSocket and admin API listening");
    let stopping = async move {
        tokio::select! {
            _ = terminate.wait_for(|t| *t) => {}
            _ = restart_rx.recv() => {}
        }
        let _ = stop_tx.send(true);
    };
    axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>())
        .with_graceful_shutdown(stopping)
        .await?;

    pump.abort();
    saver.abort();
    persist(&node, &state_dir);
    node.shutdown().await;
    Ok(())
}

fn strings(addrs: &[libp2p_rtc::Multiaddr]) -> Vec<String> {
    addrs.iter().map(ToString::to_string).collect()
}

fn persist(node: &Node, state_dir: &Path) {
    let save = |path: &Path, json: serde_json::Result<Vec<u8>>| {
        if let Err(e) = json.map_err(|e| e.to_string()).and_then(|j| settings::write_atomically(path, &j).map_err(|e| e.to_string())) {
            tracing::error!(path = %path.display(), error = %e, "saving state failed");
        }
    };
    save(&state_dir.join("ledger.json"), serde_json::to_vec(&node.ledger()));
    let book = node.relay_book();
    if !book.relays.is_empty() {
        save(&state_dir.join("relays.json"), serde_json::to_vec_pretty(&book));
    }
    let peers = node.peer_book();
    if !peers.peers.is_empty() {
        save(&state_dir.join("peers.json"), serde_json::to_vec_pretty(&peers));
    }
}

fn load_or_create_keypair(path: &Path) -> Result<Keypair, Fail> {
    match std::fs::read(path) {
        Ok(bytes) => Ok(Keypair::from_protobuf_encoding(&bytes)?),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let keypair = Keypair::generate_ed25519();
            settings::write_atomically(path, &keypair.to_protobuf_encoding()?)?;
            tracing::info!(path = %path.display(), "created a new identity");
            Ok(keypair)
        }
        Err(e) => Err(format!("reading {}: {e}", path.display()).into()),
    }
}

fn load_json<T: serde::de::DeserializeOwned + Default>(path: &Path) -> Result<T, Fail> {
    match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(|e| format!("{} is unreadable: {e}", path.display()).into()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(T::default()),
        Err(e) => Err(format!("reading {}: {e}", path.display()).into()),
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

/// Equal-time comparison, so a token can't be guessed byte by byte from response times.
pub fn same_secret(given: &str, expected: &str) -> bool {
    given.len() == expected.len() && given.bytes().zip(expected.bytes()).fold(0u8, |acc, (a, b)| acc | (a ^ b)) == 0
}

pub fn bearer(headers: &HeaderMap) -> Option<&str> {
    headers.get("authorization")?.to_str().ok()?.strip_prefix("Bearer ")
}

/// Browsers send an Origin; only listed ones may connect, so web pages can't drive the node.
/// The node's own pages (same origin) may too, if they were loaded from an IP address or
/// `localhost`: a DNS name could be rebound to us by a hostile page, which then counts as
/// same-origin.
pub fn origin_allowed(app: &App, headers: &HeaderMap) -> bool {
    let Some(origin) = headers.get("origin").and_then(|o| o.to_str().ok()) else { return true };
    if app.settings.allow_origin.as_ref().is_some_and(|allowed| allowed.iter().any(|a| a == origin)) {
        return true;
    }
    let host = headers.get("host").and_then(|h| h.to_str().ok()).unwrap_or_default();
    origin == format!("http://{host}") && host_is_literal(host)
}

/// Pages served from this machine's loopback (`http://localhost:5173`, `http://127.0.0.1:8080`,
/// `https://[::1]`, any port): allowed on /v2, so local apps don't each need `--allow-origin`.
/// Only literal loopback hosts, which no DNS answer can point elsewhere.
pub fn loopback_origin(headers: &HeaderMap) -> bool {
    headers.get("origin").and_then(|o| o.to_str().ok()).is_some_and(is_loopback_origin)
}

fn is_loopback_origin(origin: &str) -> bool {
    let Some(host) = origin.strip_prefix("http://").or_else(|| origin.strip_prefix("https://")) else { return false };
    // The host, and what follows it: nothing, or `:` and a port.
    let (name, rest) = match host.strip_prefix("[::1]") {
        Some(rest) => ("[::1]", rest),
        None => host.find(':').map_or((host, ""), |i| host.split_at(i)),
    };
    let port_ok = rest.is_empty() || rest.strip_prefix(':').is_some_and(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()));
    ["localhost", "127.0.0.1", "[::1]"].contains(&name) && port_ok
}

/// `127.0.0.1:7700`, `[::1]:7700`, `localhost:7700`: a host no DNS answer can redirect.
fn host_is_literal(host: &str) -> bool {
    if host.starts_with('[') {
        return host.split(']').next().is_some_and(|ip| ip[1..].parse::<std::net::Ipv6Addr>().is_ok());
    }
    let name = host.rsplit_once(':').map_or(host, |(name, _)| name);
    name == "localhost" || name.parse::<std::net::IpAddr>().is_ok()
}

async fn websocket_v1(
    state: State<Arc<App>>,
    from: ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    query: Query<std::collections::HashMap<String, String>>,
    upgrade: WebSocketUpgrade,
) -> Response {
    websocket(state, from, headers, query, upgrade, 1).await
}

async fn websocket_v2(
    state: State<Arc<App>>,
    from: ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    query: Query<std::collections::HashMap<String, String>>,
    upgrade: WebSocketUpgrade,
) -> Response {
    websocket(state, from, headers, query, upgrade, 2).await
}

async fn websocket(
    State(app): State<Arc<App>>,
    ConnectInfo(_from): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(query): Query<std::collections::HashMap<String, String>>,
    upgrade: WebSocketUpgrade,
    version: u8,
) -> Response {
    let allowed = origin_allowed(&app, &headers) || (version >= 2 && loopback_origin(&headers));
    if !allowed {
        return (StatusCode::FORBIDDEN, "origin not allowed").into_response();
    }
    if let Some(token) = &app.settings.token {
        let given = bearer(&headers).or(query.get("token").map(String::as_str));
        if !given.is_some_and(|g| same_secret(g, token)) {
            return (StatusCode::UNAUTHORIZED, "missing or wrong token").into_response();
        }
    }
    upgrade
        .protocols([if version == 1 { "libp2p-rtc.v1" } else { "libp2p-rtc.v2" }])
        .max_message_size(4 + MAX_MESSAGE)
        .max_frame_size(4 + MAX_MESSAGE)
        .on_upgrade(move |socket| async move {
            app.sessions.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            session::run(socket, app.clone(), version).await;
            app.sessions.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        })
}

#[cfg(test)]
mod tests {
    use super::is_loopback_origin;

    #[test]
    fn loopback_origins_are_pages_on_this_machine_only() {
        for ok in ["http://localhost:5173", "http://127.0.0.1:8080", "https://[::1]:3000", "http://localhost", "https://[::1]"] {
            assert!(is_loopback_origin(ok), "{ok}");
        }
        for bad in [
            "http://evil.com",
            "http://localhost.evil.com:80",
            "http://127.0.0.1.nip.io",
            "http://[::1].evil:1",
            "http://localhost:",
            "http://localhost:80x",
            "tauri://localhost",
            "null",
            "http://[::2]:1",
        ] {
            assert!(!is_loopback_origin(bad), "{bad}");
        }
    }
}
