//! rtc-node: a standalone libp2p-rtc node that apps drive over a WebSocket (PROTOCOL.md), with an
//! admin API on the same port. With `--is-relay` it also relays for other peers.
//!
//!   rtc-node [--state-dir DIR] [--ws-listen 127.0.0.1:7700] [--is-relay --port 4001 --external-ip IP] …
//!
//! Every option is also a key in `<state-dir>/config.json`; flags override the file. `rtc-node
//! --help` lists them. The state dir holds `identity.key`, `family.key` (optional: a relay
//! operator's family), `ledger.json`, `relays.json`, `trust.json`,
//! `peers.json` (peers we were connected to), and for nodes with public addresses `addrs`: their
//! dialable addresses, one per line.

mod admin;
mod auth;
mod lag;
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
    /// Version 3's grants, cookie and pending approvals.
    pub auth: auth::Auth,
    /// Lag probes' results (`/admin/probes`).
    pub lag: Arc<lag::Lag>,
}

fn main() -> ExitCode {
    let cli = Settings::parse();
    // Before the runtime, so its threads report to this client (Sentry's docs).
    let _reports = report::init(&cli);
    // Before any update: once replaced, Linux reports the running binary as "… (deleted)".
    let exe = std::env::current_exe();
    let recover = cli.command.is_none() && settings::effective_or_flags(&cli).auto_update.unwrap_or(true);
    if let (true, Some(_), Ok(exe)) = (recover, update::ASSET, &exe) {
        check_trial(exe);
    }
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
    let Err(e) = result else {
        if let Ok(exe) = &exe {
            update::pause_trial(exe);
        }
        return ExitCode::SUCCESS;
    };
    eprintln!("rtc-node: {e}");
    sentry::capture_message(&format!("rtc-node: {e}"), sentry::Level::Error);
    match (recover, &exe) {
        (true, Ok(exe)) if update::on_trial() => roll_back(exe, "crashed"),
        (true, Ok(exe)) => runtime.block_on(update_after_crash(exe)),
        _ => {}
    }
    ExitCode::FAILURE
}

/// A binary an update just installed that already started once without stopping cleanly (killed,
/// segfault, OOM) goes back to its predecessor.
fn check_trial(exe: &Path) {
    match update::begin_trial(exe) {
        Ok(update::Trial::Failed) => roll_back(exe, "died"),
        Ok(update::Trial::Running) => tracing::info!(within = ?update::TRIAL, "auto-update: new binary on trial"),
        Ok(update::Trial::None) => {}
        Err(e) => tracing::warn!(error = %e, "auto-update: checking the trial failed"),
    }
}

/// Puts the previous binary back and restarts into it; returns only if that fails.
fn roll_back(exe: &Path, how: &str) {
    tracing::error!("auto-update: the new binary {how} on trial, rolling back to the previous one");
    if let Err(e) = update::roll_back(exe) {
        tracing::error!(error = %e, "rolling back failed");
        return;
    }
    if let Some(client) = sentry::Hub::current().client() {
        client.flush(Some(Duration::from_secs(2)));
    }
    tracing::error!(error = %update::restart(exe), "restarting the previous binary failed");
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
    let exe = std::env::current_exe()?;
    update::unskip(&exe);
    if update::update(&exe).await? {
        println!("updated to the nightly release");
    } else {
        println!("already the nightly release");
    }
    Ok(())
}

async fn run(cli: Settings) -> Result<(), Fail> {
    // Before any update: once replaced, Linux reports the running binary as "… (deleted)".
    let exe = std::env::current_exe()?;
    tracing::info!(version = report::version(), "starting");
    if update::on_trial() {
        let exe = exe.clone();
        tokio::spawn(async move {
            tokio::time::sleep(update::TRIAL).await;
            update::pass_trial(&exe);
        });
    }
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
        serve(cli.clone(), effective, config_path, terminate.clone(), updated.clone(), &mut tor).await?;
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
    updated: watch::Receiver<bool>,
    tor: &mut TorCache,
) -> Result<(), Fail> {
    let state_dir = effective.state_dir.clone().unwrap_or_else(|| settings::state_dir(&cli));
    std::fs::create_dir_all(&state_dir)?;
    let mut config = effective.node_config(load_or_create_keypair(&state_dir.join("identity.key"), "identity")?)?;
    let family = effective.relay_family_key.clone().or_else(|| Some(state_dir.join("family.key")).filter(|p| p.exists()));
    if let Some(path) = family {
        let family = load_or_create_keypair(&path, "relay family key")?;
        tracing::info!(family = %family.public().to_peer_id(), "relays in a family");
        config.relay_family = Some(family);
    }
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
    config.trust = load_json(&state_dir.join("trust.json"))?;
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
        auth: auth::Auth::load(&state_dir, effective.token.clone())?,
        lag: Arc::new(lag::Lag::load(&state_dir)),
    });

    let onion_only = effective.onion_only.unwrap_or(false);
    let probing = (effective.probe.unwrap_or(true) && !onion_only).then(|| {
        let collector = effective.collector.clone().unwrap_or_else(|| lag::DEFAULT_COLLECTOR.to_owned());
        let every = effective.report_interval_secs.map(Duration::from_secs);
        let reporting = match effective.report.unwrap_or(true) {
            true if collector.ends_with(".onion") || collector.contains(':') => Some(lag::Reporting { tor: app.tor.clone(), collector, every, difficulty: effective.report_difficulty }),
            true => {
                tracing::warn!(%collector, "lag reports need the collector's onion address; not sending any");
                None
            }
            false => None,
        };
        lag::spawn(node.clone(), app.lag.clone(), effective.probe_interval_secs.map(Duration::from_secs), reporting)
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
        .route("/v3", get(websocket_v3))
        .route("/approve/{id}", get(auth::approve_page).post(auth::approve))
        .route("/admin/grants", get(auth::grants))
        .route("/admin/grants/{id}", axum::routing::delete(auth::revoke))
        .route("/", get(admin::ui))
        .route("/admin", get(admin::show))
        .route("/admin/graph", get(admin::graph))
        .route("/admin/graph.svg", get(admin::graph_svg))
        .route("/admin/probes", get(admin::probes))
        .route("/admin/config", patch(admin::change))
        .route("/admin/relays/{id}/block", axum::routing::post(admin::block_relay).delete(admin::block_relay))
        .route("/admin/trust/{id}", axum::routing::put(admin::set_trust).delete(admin::set_trust))
        .with_state(app.clone());
    let listener = tokio::net::TcpListener::bind(effective.ws_listen()).await.map_err(|e| format!("{}: {e}", effective.ws_listen()))?;
    tracing::info!(addr = %listener.local_addr()?, "WebSocket and admin API listening");
    let stopping = {
        let node = node.clone();
        async move {
            let restarting = tokio::select! {
                _ = terminate.wait_for(|t| *t) => *updated.borrow(),
                _ = restart_rx.recv() => true,
            };
            // Before the sessions go, which resets their channels: peers learn whether we'll be back.
            node.say_goodbye(restarting).await;
            let _ = stop_tx.send(true);
        }
    };
    axum::serve(listener, router.into_make_service_with_connect_info::<SocketAddr>())
        .with_graceful_shutdown(stopping)
        .await?;

    pump.abort();
    saver.abort();
    if let Some(probing) = probing {
        probing.abort();
    }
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
    let trust = node.trust().trusted;
    if !trust.is_empty() || state_dir.join("trust.json").exists() {
        save(&state_dir.join("trust.json"), serde_json::to_vec_pretty(&trust));
    }
}

fn load_or_create_keypair(path: &Path, what: &str) -> Result<Keypair, Fail> {
    match std::fs::read(path) {
        Ok(bytes) => Ok(Keypair::from_protobuf_encoding(&bytes)?),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let keypair = Keypair::generate_ed25519();
            settings::write_atomically(path, &keypair.to_protobuf_encoding()?)?;
            tracing::info!(path = %path.display(), "created a new {what}");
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

async fn websocket_v3(
    state: State<Arc<App>>,
    from: ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    query: Query<std::collections::HashMap<String, String>>,
    upgrade: WebSocketUpgrade,
) -> Response {
    websocket(state, from, headers, query, upgrade, 3).await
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
    let client = session::Client {
        origin: headers.get("origin").and_then(|o| o.to_str().ok()).map(str::to_owned),
        query_token: query.get("token").cloned(),
        host: headers.get("host").and_then(|h| h.to_str().ok()).map_or_else(|| app.settings.ws_listen().to_string(), str::to_owned),
    };
    // Version 3 decides itself what each page or program may do (auth.rs).
    if version >= 3 {
        return upgrade
            .protocols(["libp2p-rtc.v3"])
            .max_message_size(4 + MAX_MESSAGE)
            .max_frame_size(4 + MAX_MESSAGE)
            .on_upgrade(move |socket| async move {
                app.sessions.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                session::run(socket, app.clone(), version, client).await;
                app.sessions.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            });
    }
    if !origin_allowed(&app, &headers) {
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
            session::run(socket, app.clone(), version, client).await;
            app.sessions.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        })
}

