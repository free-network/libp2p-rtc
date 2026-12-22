//! Version 3's permissions (PROTOCOL.md, *Version 3*): grants, the `fs` cookie challenge, and the
//! approval page behind the `ui` challenge.
//!
//!   GET    /approve/{id}        the approval page for one pending request (loopback only)
//!   POST   /approve/{id}        the user's decision (form: decision, csrf)
//!   GET    /admin/grants        grants, without their tokens
//!   DELETE /admin/grants/{id}   revokes a grant and closes its sessions

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::extract::{ConnectInfo, Form, Path as UrlPath, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::Json;
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::sync::{broadcast, mpsc};

use crate::App;

/// How long a pending request (the `ui` challenge) and a redirect code stay good.
const PENDING_FOR: Duration = Duration::from_secs(10 * 60);
const CODE_FOR: Duration = Duration::from_secs(5 * 60);

/// What an app may do.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Scopes {
    /// Protocol prefixes it may register and open.
    pub protocols: Vec<String>,
    /// `status`, `graph` and `node` events.
    pub status: bool,
    /// App topic prefixes it may subscribe and publish to (grants from before topics have none).
    #[serde(default)]
    pub topics: Vec<String>,
    /// Signature domain prefixes it may have the node sign under (`sign`).
    #[serde(default)]
    pub sign: Vec<String>,
}

impl Scopes {
    pub fn all() -> Self {
        Scopes { protocols: vec!["/".into()], status: true, topics: vec!["/".into()], sign: vec!["/".into()] }
    }

    pub fn allow_sign(&self, domain: &str) -> bool {
        self.sign.iter().any(|prefix| domain.starts_with(prefix.as_str()))
    }

    pub fn allow_topic(&self, topic: &str) -> bool {
        self.topics.iter().any(|prefix| topic.starts_with(prefix.as_str()))
    }

    pub fn allow_protocol(&self, protocol: &str) -> bool {
        self.protocols.iter().any(|prefix| protocol.starts_with(prefix.as_str()))
    }
}

/// A stored approval. The token itself is only given to the app; we keep its hash.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Grant {
    pub id: String,
    token_sha256: String,
    pub app: String,
    /// The page's origin; `None` for a native program.
    pub origin: Option<String>,
    pub scopes: Scopes,
    pub created: u64,
    pub last_used: u64,
}

/// What a session may do once authorized. `grant` names the grant it came from (none for the
/// node's `--token` and the `fs` challenge), so revoking it can close the session.
#[derive(Debug, Clone)]
pub struct Authorized {
    pub grant: Option<String>,
    pub scopes: Scopes,
    pub origin: Option<String>,
}

/// The user's answer, for the session that asked (popup flow).
pub enum Decision {
    Granted { token: String, authorized: Authorized },
    Denied,
}

struct Pending {
    app: String,
    origin: Option<String>,
    scopes: Scopes,
    /// Redirect flow: where to send the browser, and the app's `state`.
    return_to: Option<(String, String)>,
    /// Ties the form to the page we served.
    csrf: String,
    expires: Instant,
    /// The waiting session (popup flow); gone once it closed.
    session: Option<mpsc::UnboundedSender<Decision>>,
}

struct Code {
    token: String,
    origin: Option<String>,
    expires: Instant,
}

pub struct Auth {
    cookie: [u8; 32],
    pub cookie_path: PathBuf,
    grants_path: PathBuf,
    grants: Mutex<Vec<Grant>>,
    pending: Mutex<HashMap<String, Pending>>,
    codes: Mutex<HashMap<String, Code>>,
    /// The node's `--token`: every scope.
    master: Option<String>,
    /// Ids of revoked grants; sessions holding one close.
    pub revoked: broadcast::Sender<String>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

pub fn random_hex(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    getrandom::fill(&mut buf).expect("OS randomness");
    hex(&buf)
}

fn hex(bytes: &[u8]) -> String {
    data_encoding::HEXLOWER.encode(bytes)
}

fn sha256_hex(text: &str) -> String {
    hex(&Sha256::digest(text.as_bytes()))
}

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

/// HMAC-SHA256(cookie, label ‖ node nonce ‖ client nonce), as in Tor's SAFECOOKIE.
fn fs_proof(cookie: &[u8], label: &str, node_nonce: &[u8], client_nonce: &[u8]) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(cookie).expect("HMAC takes any key");
    mac.update(label.as_bytes());
    mac.update(node_nonce);
    mac.update(client_nonce);
    mac.finalize().into_bytes().to_vec()
}

/// The `fs` challenge of one session: the nonces, and what the client must answer.
pub struct FsChallenge {
    pub node_nonce: String,
    pub node_proof: String,
    client_proof: Vec<u8>,
}

impl FsChallenge {
    pub fn verify(&self, proof_hex: &str) -> bool {
        let Ok(proof) = data_encoding::HEXLOWER_PERMISSIVE.decode(proof_hex.as_bytes()) else { return false };
        proof.len() == self.client_proof.len() && proof.iter().zip(&self.client_proof).fold(0u8, |acc, (a, b)| acc | (a ^ b)) == 0
    }
}

/// `scheme://host[:port]` of a URL, for comparing with an `Origin` header.
pub fn origin_of(url: &str) -> Option<&str> {
    let rest = url.split_once("://")?.1;
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let origin = &url[..url.len() - rest.len() + end];
    (end > 0).then_some(origin)
}

impl Auth {
    /// Reads (or creates) the cookie and the grants in `state_dir`.
    pub fn load(state_dir: &Path, master: Option<String>) -> std::io::Result<Self> {
        let cookie_path = state_dir.join("auth-cookie");
        let cookie = match std::fs::read(&cookie_path) {
            Ok(bytes) if bytes.len() == 32 => bytes.try_into().expect("32 bytes"),
            _ => {
                let mut cookie = [0u8; 32];
                getrandom::fill(&mut cookie).expect("OS randomness");
                write_private(&cookie_path, &cookie)?;
                cookie
            }
        };
        let grants_path = state_dir.join("grants.json");
        let grants = match std::fs::read(&grants_path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|e| std::io::Error::other(format!("{}: {e}", grants_path.display())))?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e),
        };
        Ok(Auth {
            cookie,
            cookie_path,
            grants_path,
            grants: Mutex::new(grants),
            pending: Mutex::default(),
            codes: Mutex::default(),
            master,
            revoked: broadcast::channel(16).0,
        })
    }

    fn save(&self, grants: &[Grant]) {
        let json = serde_json::to_vec_pretty(grants).expect("grants serialize");
        if let Err(e) = write_private(&self.grants_path, &json) {
            tracing::error!(path = %self.grants_path.display(), error = %e, "saving grants failed");
        }
    }

    /// A token from `hello` (or `?token=`), for a session with `origin`.
    pub fn check_token(&self, token: &str, origin: Option<&str>) -> Result<Authorized, &'static str> {
        if self.master.as_deref().is_some_and(|master| crate::same_secret(token, master)) {
            return Ok(Authorized { grant: None, scopes: Scopes::all(), origin: origin.map(str::to_owned) });
        }
        let hash = sha256_hex(token);
        let mut grants = lock(&self.grants);
        let grant = grants.iter_mut().find(|g| crate::same_secret(&g.token_sha256, &hash)).ok_or("unknown token")?;
        if grant.origin.as_deref() != origin {
            return Err("the token is for another origin");
        }
        grant.last_used = now();
        let authorized = Authorized { grant: Some(grant.id.clone()), scopes: grant.scopes.clone(), origin: grant.origin.clone() };
        let snapshot = grants.clone();
        drop(grants);
        self.save(&snapshot);
        Ok(authorized)
    }

    /// A redirect flow's code: the grant's token, once, from the origin it was approved for.
    pub fn exchange_code(&self, code: &str, origin: Option<&str>) -> Result<(Authorized, String), &'static str> {
        let found = lock(&self.codes).remove(code).ok_or("unknown or used code")?;
        if found.expires <= Instant::now() {
            return Err("the code expired");
        }
        if found.origin.as_deref() != origin {
            return Err("the code is for another origin");
        }
        let authorized = self.check_token(&found.token, origin)?;
        Ok((authorized, found.token))
    }

    /// Starts an `fs` challenge with the client's nonce (hex, 32 bytes).
    pub fn fs_challenge(&self, client_nonce: &str) -> Option<FsChallenge> {
        let client = data_encoding::HEXLOWER_PERMISSIVE.decode(client_nonce.as_bytes()).ok().filter(|n| n.len() == 32)?;
        let mut node = [0u8; 32];
        getrandom::fill(&mut node).expect("OS randomness");
        Some(FsChallenge {
            node_nonce: hex(&node),
            node_proof: hex(&fs_proof(&self.cookie, "libp2p-rtc node", &node, &client)),
            client_proof: fs_proof(&self.cookie, "libp2p-rtc client", &node, &client),
        })
    }

    /// Asks the user (the `ui` challenge); returns the request's id. `session` hears the answer.
    pub fn request(
        &self,
        app: String,
        origin: Option<String>,
        scopes: Scopes,
        return_to: Option<(String, String)>,
        session: mpsc::UnboundedSender<Decision>,
    ) -> String {
        let id = random_hex(16);
        let pending = Pending { app, origin, scopes, return_to, csrf: random_hex(16), expires: Instant::now() + PENDING_FOR, session: Some(session) };
        let mut all = lock(&self.pending);
        all.retain(|_, p| p.expires > Instant::now());
        all.insert(id.clone(), pending);
        id
    }

    /// The user's decision on request `id`: where to send the browser next, if anywhere.
    fn decide(&self, id: &str, csrf: &str, approve: bool) -> Result<Option<String>, &'static str> {
        let pending = {
            let mut all = lock(&self.pending);
            match all.get(id) {
                Some(p) if p.expires > Instant::now() && crate::same_secret(csrf, &p.csrf) => all.remove(id).expect("found above"),
                Some(p) if p.expires > Instant::now() => return Err("the form doesn't belong to this request"),
                _ => return Err("unknown or expired request"),
            }
        };
        let redirect = |result: &str| pending.return_to.as_ref().map(|(to, state)| format!("{to}#{result}&state={}", urlencode(state)));
        if !approve {
            if let Some(session) = &pending.session {
                let _ = session.send(Decision::Denied);
            }
            return Ok(redirect("rtc-denied"));
        }
        let token = random_hex(32);
        let grant = Grant {
            id: random_hex(8),
            token_sha256: sha256_hex(&token),
            app: pending.app.clone(),
            origin: pending.origin.clone(),
            scopes: pending.scopes.clone(),
            created: now(),
            last_used: now(),
        };
        tracing::info!(app = %grant.app, origin = ?grant.origin, scopes = ?grant.scopes, "app approved");
        let authorized = Authorized { grant: Some(grant.id.clone()), scopes: grant.scopes.clone(), origin: grant.origin.clone() };
        {
            let mut grants = lock(&self.grants);
            grants.push(grant);
            let snapshot = grants.clone();
            drop(grants);
            self.save(&snapshot);
        }
        if let Some(session) = &pending.session {
            let _ = session.send(Decision::Granted { token: token.clone(), authorized });
        }
        Ok(match &pending.return_to {
            Some(_) => {
                let code = random_hex(16);
                let expires = Instant::now() + CODE_FOR;
                let mut codes = lock(&self.codes);
                codes.retain(|_, c| c.expires > Instant::now());
                codes.insert(code.clone(), Code { token, origin: pending.origin.clone(), expires });
                redirect(&format!("rtc-code={code}"))
            }
            None => None,
        })
    }

    pub fn list(&self) -> Vec<Grant> {
        lock(&self.grants).clone()
    }

    pub fn revoke(&self, id: &str) -> bool {
        let mut grants = lock(&self.grants);
        let before = grants.len();
        grants.retain(|g| g.id != id);
        let removed = grants.len() != before;
        let snapshot = grants.clone();
        drop(grants);
        if removed {
            self.save(&snapshot);
            let _ = self.revoked.send(id.to_owned());
        }
        removed
    }
}

/// Written with mode 0600 where that exists: the cookie and the grants are secrets.
fn write_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    crate::settings::write_atomically(path, bytes)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

fn urlencode(text: &str) -> String {
    text.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => (b as char).to_string(),
            _ => format!("%{b:02X}"),
        })
        .collect()
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;").replace('\'', "&#39;")
}

/// The approval page must never be framed (clickjacking) or cached.
fn page(status: StatusCode, body: String) -> Response {
    let headers = [
        (header::CONTENT_SECURITY_POLICY, "default-src 'none'; style-src 'unsafe-inline'; form-action 'self' http: https:; frame-ancestors 'none'"),
        (header::X_FRAME_OPTIONS, "DENY"),
        (header::CACHE_CONTROL, "no-store"),
        (header::REFERRER_POLICY, "no-referrer"),
    ];
    let html = format!(
        "<!doctype html><html><head><meta charset=utf-8><meta name=viewport content='width=device-width'>\
         <title>rtc-node: allow an app?</title><style>body{{font:16px system-ui,sans-serif;max-width:34em;margin:3em auto;padding:0 1em}}\
         code{{background:#8882;padding:0 .3em}}button{{font-size:1em;padding:.5em 1.2em;margin-right:.6em}}</style></head><body>{body}</body></html>"
    );
    (status, headers, Html(html)).into_response()
}

fn loopback_only(from: SocketAddr) -> Result<(), Response> {
    if from.ip().is_loopback() {
        Ok(())
    } else {
        Err(page(StatusCode::FORBIDDEN, "<p>Apps can only be approved from this machine.</p>".into()))
    }
}

pub async fn approve_page(State(app): State<Arc<App>>, ConnectInfo(from): ConnectInfo<SocketAddr>, UrlPath(id): UrlPath<String>) -> Response {
    if let Err(denied) = loopback_only(from) {
        return denied;
    }
    let all = lock(&app.auth.pending);
    let Some(p) = all.get(&id).filter(|p| p.expires > Instant::now()) else {
        return page(StatusCode::NOT_FOUND, "<p>This request is unknown or has expired. Start again from the app.</p>".into());
    };
    let who = match &p.origin {
        Some(origin) => format!("the page at <code>{}</code>", escape(origin)),
        None => "a program on this machine".into(),
    };
    let protocols = p.scopes.protocols.iter().map(|pr| format!("<li>channels on <code>{}</code>…</li>", escape(pr))).collect::<String>();
    let protocols = protocols + &p.scopes.topics.iter().map(|t| format!("<li>messages on topics <code>{}</code>…</li>", escape(t))).collect::<String>();
    let protocols = protocols + &p.scopes.sign.iter().map(|d| format!("<li>signatures as this node, for <code>{}</code>…</li>", escape(d))).collect::<String>();
    let status = if p.scopes.status { "<li>who this node is connected to (status, graph)</li>" } else { "" };
    page(
        StatusCode::OK,
        format!(
            "<h1>Allow “{}”?</h1><p>{who} wants to use this libp2p-rtc node:</p><ul>{protocols}{status}</ul>\
             <form method=post><input type=hidden name=csrf value='{}'>\
             <button name=decision value=approve>Allow</button><button name=decision value=deny>Deny</button></form>",
            escape(&p.app),
            escape(&p.csrf),
        ),
    )
}

#[derive(Deserialize)]
pub struct DecisionForm {
    decision: String,
    csrf: String,
}

pub async fn approve(
    State(app): State<Arc<App>>,
    ConnectInfo(from): ConnectInfo<SocketAddr>,
    UrlPath(id): UrlPath<String>,
    Form(form): Form<DecisionForm>,
) -> Response {
    if let Err(denied) = loopback_only(from) {
        return denied;
    }
    let approve = form.decision == "approve";
    match app.auth.decide(&id, &form.csrf, approve) {
        Ok(Some(to)) => (StatusCode::SEE_OTHER, [(header::LOCATION, to)]).into_response(),
        Ok(None) => page(StatusCode::OK, format!("<p>{} You can close this window.</p>", if approve { "Allowed." } else { "Denied." })),
        Err(why) => page(StatusCode::BAD_REQUEST, format!("<p>{}</p>", escape(why))),
    }
}

pub async fn grants(State(app): State<Arc<App>>, ConnectInfo(from): ConnectInfo<SocketAddr>, headers: HeaderMap) -> Response {
    if let Err(denied) = crate::admin::authorize(&app, from, &headers) {
        return denied;
    }
    Json(json!(app.auth.list())).into_response()
}

pub async fn revoke(
    State(app): State<Arc<App>>,
    ConnectInfo(from): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
) -> Response {
    if let Err(denied) = crate::admin::authorize(&app, from, &headers) {
        return denied;
    }
    if app.auth.revoke(&id) {
        StatusCode::NO_CONTENT.into_response()
    } else {
        (StatusCode::NOT_FOUND, Json(json!({ "error": "no such grant" }))).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn origins_of_urls() {
        assert_eq!(origin_of("https://app.example:8443/cb?x#y"), Some("https://app.example:8443"));
        assert_eq!(origin_of("http://localhost:5173"), Some("http://localhost:5173"));
        assert_eq!(origin_of("http://[::1]:3000/"), Some("http://[::1]:3000"));
        assert_eq!(origin_of("nonsense"), None);
        assert_eq!(origin_of("http:///path"), None);
    }

    #[test]
    fn grants_codes_and_the_fs_challenge() {
        let dir = std::env::temp_dir().join(format!("rtc-auth-test-{}", random_hex(4)));
        std::fs::create_dir_all(&dir).unwrap();
        let auth = Auth::load(&dir, Some("master".into())).unwrap();
        assert_eq!(auth.check_token("master", None).unwrap().scopes, Scopes::all());

        // Approved with a redirect: the code works once, from the same origin, and yields the token.
        let (tx, mut rx) = mpsc::unbounded_channel();
        let scopes = Scopes { protocols: vec!["/app/".into()], status: false, topics: vec!["/app/".into()], sign: vec![] };
        let origin = Some("http://localhost:5173".to_owned());
        let return_to = Some(("http://localhost:5173/cb".to_owned(), "s t".to_owned()));
        let id = auth.request("App".into(), origin.clone(), scopes.clone(), return_to, tx);
        assert_eq!(auth.decide(&id, "wrong", true), Err("the form doesn't belong to this request"));
        let csrf = lock(&auth.pending)[&id].csrf.clone();
        let to = auth.decide(&id, &csrf, true).unwrap().unwrap();
        assert!(to.starts_with("http://localhost:5173/cb#rtc-code=") && to.ends_with("&state=s%20t"), "{to}");
        let Ok(Decision::Granted { token, .. }) = rx.try_recv() else { panic!("the session heard nothing") };
        let code = to.split("rtc-code=").nth(1).unwrap().split('&').next().unwrap();
        assert!(auth.exchange_code(code, Some("http://evil.example")).is_err());
        let code_again = code.to_owned();
        assert!(auth.exchange_code(&code_again, origin.as_deref()).is_err(), "a failed exchange used it up");
        assert_eq!(auth.check_token(&token, origin.as_deref()).unwrap().scopes, scopes);
        assert_eq!(auth.check_token(&token, None).unwrap_err(), "the token is for another origin");

        // Grants survive a restart; revoking one ends it.
        let reloaded = Auth::load(&dir, None).unwrap();
        let grant = reloaded.check_token(&token, origin.as_deref()).unwrap().grant.unwrap();
        assert!(reloaded.revoke(&grant));
        assert_eq!(reloaded.check_token(&token, origin.as_deref()).unwrap_err(), "unknown token");

        // fs: the node proves the cookie first; only the right client proof passes.
        let client_nonce = random_hex(32);
        let challenge = auth.fs_challenge(&client_nonce).unwrap();
        let cookie = std::fs::read(&auth.cookie_path).unwrap();
        let nonces = |h: &str| data_encoding::HEXLOWER.decode(h.as_bytes()).unwrap();
        let (node, client) = (nonces(&challenge.node_nonce), nonces(&client_nonce));
        assert_eq!(challenge.node_proof, hex(&fs_proof(&cookie, "libp2p-rtc node", &node, &client)));
        assert!(challenge.verify(&hex(&fs_proof(&cookie, "libp2p-rtc client", &node, &client))));
        assert!(!challenge.verify(&challenge.node_proof));
        assert!(auth.fs_challenge("short").is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
