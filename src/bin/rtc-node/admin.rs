//! Admin API, next to the WebSocket: show the config and node, change the config file.
//!
//!   GET   /admin         config (file, flags, effective), status, addresses, sessions
//!   PATCH /admin/config  JSON object of settings to change; `null` removes a key. Written to the
//!                        config file, then the node restarts with it. Flags still win.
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

use crate::settings::{from_object, load_file, merge, overridden, to_object, write_atomically};
use crate::{bearer, origin_allowed, same_secret, App};

fn authorize(app: &App, from: SocketAddr, headers: &HeaderMap) -> Result<(), Response> {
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
    Json(json!({
        "configPath": app.config_path,
        "file": to_object(&file),
        "cli": to_object(&app.cli),
        "effective": to_object(&app.settings),
        "status": status,
        "addrs": app.node.addresses().await.map(|a| a.iter().map(ToString::to_string).collect::<Vec<_>>()).unwrap_or_default(),
        "hint": *app.hint.borrow(),
        "sessions": app.sessions.load(Ordering::Relaxed),
    }))
    .into_response()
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
