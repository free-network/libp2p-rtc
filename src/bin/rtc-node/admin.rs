//! Admin API, next to the WebSocket: show the config and node, change the config file.
//!
//!   GET   /admin         config (file, flags, effective), status, credit balances, addresses,
//!                        hint, sessions, open channels
//!   GET   /admin/graph.svg  the connection graph, rendered by the node (`Node::graph`)
//!   GET   /admin/graph   a page polling it (`?token=` for --admin-token)
//!   GET   /admin/probes  the lag probes of the last week (lag.rs), oldest first
//!   GET   /admin/flow    flow control now: channels' windows, replicator queues, sessions
//!   GET   /              the admin web UI (ui/index.html), built on these endpoints
//!   PATCH /admin/config  JSON object of settings to change; `null` removes a key. Written to the
//!                        config file, then the node restarts with it. Flags still win.
//!   GET/DELETE /admin/grants…  apps allowed through protocol v3 (auth.rs)
//!   POST/DELETE /admin/relays/{id}/block  block or unblock a relay (plans/trust.md)
//!   PUT/DELETE /admin/trust/{id}  trust a peer to judge relays (`{"weight": 1..100}`), or stop
//!
//! With `--admin-token`, requests need `Authorization: Bearer <admin-token>`; without, they must
//! come from loopback.

use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use libp2p_rtc::Keypair;
use serde_json::{json, Map, Value};

use crate::settings::{self, from_object, load_file, merge, overridden, to_object, write_atomically};
use crate::{bearer, origin_allowed, same_secret, App};

pub fn authorize(app: &App, from: SocketAddr, headers: &HeaderMap) -> Result<(), Response> {
    if !origin_allowed(app, headers) {
        return Err((StatusCode::FORBIDDEN, "origin not allowed").into_response());
    }
    let allowed = match &app.settings.admin_token {
        Some(token) => bearer(headers).is_some_and(|given| same_secret(given, token)),
        None => from.ip().is_loopback(),
    };
    if allowed {
        Ok(())
    } else {
        Err((StatusCode::UNAUTHORIZED, "admin needs --admin-token, or a connection from loopback").into_response())
    }
}

fn error(status: StatusCode, message: impl ToString) -> Response {
    (status, Json(json!({ "error": message.to_string() }))).into_response()
}

pub async fn show(State(app): State<Arc<App>>, ConnectInfo(from): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Response {
    if let Err(denied) = authorize(&app, from, &headers) {
        return denied;
    }
    let file = match load_file(&app.config_path) {
        Ok(file) => file,
        Err(e) => return error(StatusCode::INTERNAL_SERVER_ERROR, e),
    };
    let status = match app.node.status().await {
        Ok(status) => serde_json::to_value(status).expect("status serializes"),
        Err(e) => return error(StatusCode::SERVICE_UNAVAILABLE, e),
    };
    let ledger = app.node.ledger();
    // Positive: the peer (mostly a relay) gave us more than we gave it.
    let balances: serde_json::Map<String, Value> =
        ledger.accounts.keys().map(|peer| (peer.to_string(), json!(ledger.balance(peer) as f64))).collect();
    let book = app.node.relay_book();
    let bootstrap: Vec<String> = book.relays.iter().filter(|(_, r)| r.bootstrap).map(|(id, _)| id.to_string()).collect();
    // Every relay we know, with how it has treated us (plans/trust.md, layer 1).
    let relay_book: Vec<Value> = book
        .relays
        .iter()
        .map(|(id, r)| {
            json!({
                "id": id.to_string(),
                "addrs": r.addrs.iter().map(ToString::to_string).collect::<Vec<_>>(),
                "bootstrap": r.bootstrap,
                "blocked": r.blocked,
                "standing": r.standing(),
                "score": r.score.value(),
                "evidence": r.score.evidence(),
                "failures": r.failures,
                "lastReachable": r.last_reachable,
                // How full it says it is (plans/relay-selection.md, §3), and its operator family.
                "load": r.load_now(),
                "family": r.family.map(|f| f.to_string()),
                // Flags against it from peers we trust (and contradictions), with their weight.
                "flags": app.node.flags_against(id).iter().map(|(f, weight)| json!({
                    "flagger": f.flagger.to_string(), "kind": f.kind, "weight": weight, "score": f.score, "issued": f.issued,
                })).collect::<Vec<_>>(),
            })
        })
        .collect();
    Json(json!({
        "version": crate::report::version(),
        "configPath": app.config_path,
        "options": settings::options(),
        "balances": balances,
        "bootstrapRelays": bootstrap,
        "relayBook": relay_book,
        // The latest relay choices: candidates with their rank keys, picks and how they went.
        "relayDecisions": book.decisions,
        "trust": app.node.trust(),
        // Peers the user might want to trust; the UI asks before trusting any.
        "trustSuggestions": app.node.trust_suggestions(),
        "file": to_object(&file),
        "cli": to_object(&app.cli),
        "effective": to_object(&app.settings),
        "status": status,
        "addrs": app.node.addresses().await.map(|a| a.iter().map(ToString::to_string).collect::<Vec<_>>()).unwrap_or_default(),
        "hint": *app.hint.borrow(),
        "sessions": app.sessions.load(Ordering::Relaxed),
        "grants": app.auth.list(),
        "channels": crate::session::OPEN_CHANNELS.load(Ordering::Relaxed),
    }))
    .into_response()
}

/// Flow control right now (PROTOCOL.md, *Admin API*): cheap enough to poll every few seconds.
pub async fn flow(State(app): State<Arc<App>>, ConnectInfo(from): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Response {
    if let Err(denied) = authorize(&app, from, &headers) {
        return denied;
    }
    let sessions: Vec<Value> = {
        let gauges = app.session_gauges.lock().expect("gauges lock poisoned");
        gauges.iter().filter_map(std::sync::Weak::upgrade).map(|g| g.json()).collect()
    };
    let mut flow = serde_json::to_value(app.node.flow()).expect("flow serializes");
    flow["sessions"] = sessions.into();
    Json(flow).into_response()
}

// The pages need no auth: they're static, and fetch /admin like any other client.

pub async fn ui() -> axum::response::Html<&'static str> {
    axum::response::Html(include_str!("ui/index.html"))
}

pub async fn graph() -> axum::response::Html<&'static str> {
    axum::response::Html(include_str!("ui/graph.html"))
}

pub async fn graph_svg(State(app): State<Arc<App>>, ConnectInfo(from): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Response {
    if let Err(denied) = authorize(&app, from, &headers) {
        return denied;
    }
    match app.node.graph().await {
        Ok(svg) => ([(axum::http::header::CONTENT_TYPE, "image/svg+xml")], svg).into_response(),
        Err(e) => error(StatusCode::SERVICE_UNAVAILABLE, e),
    }
}

pub async fn change(
    State(app): State<Arc<App>>,
    ConnectInfo(from): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(changes): Json<Map<String, Value>>,
) -> Response {
    if let Err(denied) = authorize(&app, from, &headers) {
        return denied;
    }
    let mut file = match load_file(&app.config_path) {
        Ok(file) => to_object(&file),
        Err(e) => return error(StatusCode::INTERNAL_SERVER_ERROR, e),
    };
    for (key, value) in &changes {
        if value.is_null() {
            file.remove(key);
        } else {
            file.insert(key.clone(), value.clone());
        }
    }
    // Check the result before writing it: unknown keys, wrong types, inconsistent options.
    let new = match from_object(file) {
        Ok(new) => new,
        Err(e) => return error(StatusCode::BAD_REQUEST, e),
    };
    let effective = merge(&new, &app.cli);
    if let Err(e) = effective.node_config(Keypair::generate_ed25519()) {
        return error(StatusCode::BAD_REQUEST, e);
    }
    let json = serde_json::to_vec_pretty(&to_object(&new)).expect("settings serialize");
    if let Err(e) = write_atomically(&app.config_path, &json) {
        return error(StatusCode::INTERNAL_SERVER_ERROR, format!("{}: {e}", app.config_path.display()));
    }
    tracing::info!(?changes, path = %app.config_path.display(), "config changed through the admin API");
    let cli_keys = overridden(&app.cli);
    let shadowed: Vec<&String> = changes.keys().filter(|k| cli_keys.contains(k)).collect();
    let _ = app.restart.send(());
    Json(json!({
        "file": to_object(&new),
        "effective": to_object(&effective),
        "overriddenByFlags": shadowed,
        "restarting": true,
    }))
    .into_response()
}

pub async fn probes(State(app): State<Arc<App>>, ConnectInfo(from): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Response {
    if let Err(denied) = authorize(&app, from, &headers) {
        return denied;
    }
    let records: Vec<crate::lag::Record> = app.lag.records.lock().unwrap_or_else(|e| e.into_inner()).iter().cloned().collect();
    Json(json!({ "probes": records, "version": crate::lag::version() })).into_response()
}

/// `POST` blocks the relay, `DELETE` unblocks it; saved to `relays.json` at once.
pub async fn block_relay(
    State(app): State<Arc<App>>,
    ConnectInfo(from): ConnectInfo<SocketAddr>,
    method: axum::http::Method,
    headers: HeaderMap,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> Response {
    if let Err(denied) = authorize(&app, from, &headers) {
        return denied;
    }
    let Ok(relay) = id.parse::<libp2p_rtc::PeerId>() else {
        return error(StatusCode::BAD_REQUEST, "not a PeerId");
    };
    let blocked = method == axum::http::Method::POST;
    if let Err(e) = app.node.block_relay(relay, blocked).await {
        return error(StatusCode::SERVICE_UNAVAILABLE, e);
    }
    if let Some(state_dir) = app.tor_dir.parent() {
        crate::persist(&app.node, state_dir);
    }
    tracing::info!(%relay, blocked, "relay block changed through the admin API");
    StatusCode::NO_CONTENT.into_response()
}

/// `PUT {"weight": 0..100}` trusts the peer to judge relays (0 distrusts it), `DELETE` forgets it; saved to `trust.json`
/// at once. Only here and in the file: apps can't change whom the node trusts.
pub async fn set_trust(
    State(app): State<Arc<App>>,
    ConnectInfo(from): ConnectInfo<SocketAddr>,
    method: axum::http::Method,
    headers: HeaderMap,
    axum::extract::Path(id): axum::extract::Path<String>,
    body: Option<Json<Value>>,
) -> Response {
    if let Err(denied) = authorize(&app, from, &headers) {
        return denied;
    }
    let Ok(peer) = id.parse::<libp2p_rtc::PeerId>() else {
        return error(StatusCode::BAD_REQUEST, "not a PeerId");
    };
    if peer == app.node.peer_id() {
        return error(StatusCode::BAD_REQUEST, "a node doesn't trust itself");
    }
    let weight = if method == axum::http::Method::PUT {
        match body.as_ref().and_then(|b| b.get("weight")).and_then(Value::as_u64) {
            Some(w @ 0..=100) => Some(w as u8),
            _ => return error(StatusCode::BAD_REQUEST, "weight must be 0 to 100"),
        }
    } else {
        None
    };
    app.node.set_trust(peer, weight);
    if let Some(state_dir) = app.tor_dir.parent() {
        crate::persist(&app.node, state_dir);
    }
    tracing::info!(%peer, ?weight, "trust changed through the admin API");
    StatusCode::NO_CONTENT.into_response()
}
