//! The workload agent: drives one rtc-node over its WebSocket like an app does, and records every
//! send, receive and end (chaos/schema.md) for the oracle.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_tungstenite::tungstenite::Message;

use crate::wire::{self, Header, Rng, now_ms};

pub const REL: &str = "/chaos/rel/1";
pub const LIVE: &str = "/chaos/live/1";
pub const RAW: &str = "/chaos/raw/1";
pub const ECHO: &str = "/chaos/echo/1";

/// Written by the lab (nix/chaos/lab.py) for each agent. Times are ms since the epoch.
#[derive(Deserialize, Clone)]
pub struct Config {
    pub name: String,
    /// rtc-node's WebSocket and admin API, `127.0.0.1:7700`.
    pub node: String,
    /// The lab's run dir: `agents/`, `peers/`, `tickets/`.
    pub dir: PathBuf,
    pub seed: u64,
    pub recv_credit: bool,
    /// Reads this many bytes per second, returning receive credit as it goes.
    pub slow_rate: Option<u64>,
    /// Workload runs until then, drains until `drain_until`, then the mesh check.
    pub run_until: u64,
    pub drain_until: u64,
    pub rel_channels: usize,
    pub live_peers: usize,
    pub raw_every_secs: Option<u64>,
    /// Publish a stream (`mirrors` for /replicate/2).
    pub publish: Option<Publish>,
    /// Publishers whose streams to listen to.
    pub subscribe: Vec<String>,
    /// Drop the WebSocket now and then, and reconnect.
    pub churn_every_secs: Option<u64>,
    /// Names to echo 1 MiB with at the end.
    pub mesh: Vec<String>,
}

#[derive(Deserialize, Clone)]
pub struct Publish {
    pub mirrors: Option<u32>,
}

/// One line per record, flushed as written: the node may be killed, the agent not, but a run
/// that hangs still leaves everything up to then.
pub struct Log {
    file: Mutex<std::fs::File>,
    name: String,
}

impl Log {
    pub fn open(dir: &Path, name: &str) -> std::io::Result<Log> {
        std::fs::create_dir_all(dir.join("agents"))?;
        let file = std::fs::OpenOptions::new().create(true).append(true).open(dir.join("agents").join(format!("{name}.jsonl")))?;
        Ok(Log { file: Mutex::new(file), name: name.to_owned() })
    }

    pub fn rec(&self, ev: &str, mut fields: Value) {
        use std::io::Write;
        fields["t"] = now_ms().into();
        fields["ev"] = ev.into();
        let mut line = fields.to_string();
        line.push('\n');
        if let Err(e) = self.file.lock().unwrap().write_all(line.as_bytes()) {
            eprintln!("{}: writing the log: {e}", self.name);
        }
    }
}

/// What every task shares.
struct Ctx {
    cfg: Config,
    log: Log,
    rng: Mutex<Rng>,
    /// Flips to true at `run_until`: senders stop and close.
    stop: watch::Receiver<bool>,
    /// Sessions so far, to tell channel numbers of different sessions apart (`chan`).
    session: AtomicU64,
    mesh_done: AtomicBool,
    peer_id: Mutex<String>,
}

impl Ctx {
    fn rand(&self, lo: u64, hi: u64) -> u64 {
        self.rng.lock().unwrap().range(lo, hi)
    }

    fn uid(&self) -> u64 {
        self.rng.lock().unwrap().next()
    }

    fn stopped(&self) -> bool {
        *self.stop.borrow()
    }
}

#[derive(Deserialize, Clone)]
pub struct PeerInfo {
    pub name: String,
    pub peer: String,
    pub hint: Option<String>,
}

/// Every agent's `peers/<name>.json`.
pub fn peers(dir: &Path) -> Vec<PeerInfo> {
    let Ok(entries) = std::fs::read_dir(dir.join("peers")) else { return Vec::new() };
    entries
        .filter_map(|e| std::fs::read(e.ok()?.path()).ok())
        .filter_map(|bytes| serde_json::from_slice(&bytes).ok())
        .collect()
}

fn write_json(path: &Path, value: &Value) {
    let tmp = path.with_extension("tmp");
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if std::fs::write(&tmp, value.to_string()).and_then(|()| std::fs::rename(&tmp, path)).is_err() {
        eprintln!("writing {}", path.display());
    }
}

pub async fn run(cfg: Config) -> Result<(), String> {
    let log = Log::open(&cfg.dir, &cfg.name).map_err(|e| e.to_string())?;
    let (stop_tx, stop) = watch::channel(false);
    let seed = cfg.seed ^ wire::hash64(cfg.name.as_bytes());
    let ctx = Arc::new(Ctx { log, rng: Mutex::new(Rng::new(seed)), stop, session: AtomicU64::new(0), mesh_done: AtomicBool::new(false), peer_id: Mutex::default(), cfg });
    ctx.log.rec("phase", json!({ "name": "run" }));
    let until = ctx.cfg.run_until;
    let phase = ctx.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(until.saturating_sub(now_ms()))).await;
        phase.log.rec("phase", json!({ "name": "drain" }));
        let _ = stop_tx.send(true);
        // Keep the sender: dropping it would make `changed()` fail for everyone.
        std::future::pending::<()>().await;
    });
    // Until the lab says stop: other agents' mesh checks may still reach our node.
    while !ctx.cfg.dir.join("stop").exists() {
        match Conn::connect(&ctx).await {
            Ok(conn) => session(ctx.clone(), conn).await,
            Err(_) => tokio::time::sleep(Duration::from_secs(1)).await,
        }
    }
    Ok(())
}

// --- The connection to rtc-node ---

enum ChIn {
    Data(Vec<u8>),
    Ev(Value),
}

enum Route {
    Live(mpsc::UnboundedSender<ChIn>),
    /// Arrived before the task took the channel (data right after `open`'s reply).
    Early(Vec<ChIn>),
}

struct Conn {
    out: mpsc::UnboundedSender<Message>,
    pending: Mutex<HashMap<u64, oneshot::Sender<Result<Value, Value>>>>,
    routes: Mutex<HashMap<u32, Route>>,
    next_id: AtomicU64,
    closed: watch::Receiver<bool>,
    /// Session-wide events: `incoming`, `hint`.
    events: Mutex<Option<mpsc::UnboundedReceiver<Value>>>,
}

#[derive(Debug)]
struct ApiError(Value);

impl Conn {
    async fn connect(ctx: &Ctx) -> Result<Arc<Conn>, String> {
        let url = format!("ws://{}/v1", ctx.cfg.node);
        let mut request = tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(url).map_err(|e| e.to_string())?;
        request.headers_mut().insert("Sec-WebSocket-Protocol", "libp2p-rtc.v1".parse().unwrap());
        let (ws, _) = tokio_tungstenite::connect_async(request).await.map_err(|e| e.to_string())?;
        let (mut sink, mut stream) = ws.split();
        let (out, mut out_rx) = mpsc::unbounded_channel::<Message>();
        let (closed_tx, closed) = watch::channel(false);
        let (events_tx, events) = mpsc::unbounded_channel();
        let conn = Arc::new(Conn { out, pending: Mutex::default(), routes: Mutex::default(), next_id: AtomicU64::new(1), closed, events: Mutex::new(Some(events)) });
        tokio::spawn(async move {
            while let Some(message) = out_rx.recv().await {
                if sink.send(message).await.is_err() {
                    break;
                }
            }
            let _ = sink.close().await;
        });
        let reader = conn.clone();
        tokio::spawn(async move {
            while let Some(Ok(message)) = stream.next().await {
                match message {
                    Message::Text(text) => {
                        let Ok(value) = serde_json::from_str::<Value>(text.as_str()) else { continue };
                        reader.on_text(value, &events_tx);
                    }
                    Message::Binary(bytes) if bytes.len() >= 4 => {
                        let ch = u32::from_be_bytes(bytes[..4].try_into().unwrap());
                        reader.route(ch, ChIn::Data(bytes[4..].to_vec()));
                    }
                    Message::Close(_) => break,
                    _ => {}
                }
            }
            // Every channel task sees its receiver close: the session is gone.
            reader.routes.lock().unwrap().clear();
            reader.pending.lock().unwrap().clear();
            let _ = closed_tx.send(true);
        });
        Ok(conn)
    }

    fn on_text(&self, value: Value, events: &mpsc::UnboundedSender<Value>) {
        if let Some(id) = value.get("id").and_then(Value::as_u64) {
            if let Some(tx) = self.pending.lock().unwrap().remove(&id) {
                let _ = tx.send(match value.get("ok") {
                    Some(ok) => Ok(ok.clone()),
                    None => Err(value.get("err").cloned().unwrap_or(Value::Null)),
                });
            }
            return;
        }
        match (value["ev"].as_str(), value.get("ch").and_then(Value::as_u64)) {
            (Some("incoming"), _) | (Some("hint"), _) | (_, None) => {
                let _ = events.send(value);
            }
            (_, Some(ch)) => self.route(ch as u32, ChIn::Ev(value)),
        }
    }

    fn route(&self, ch: u32, item: ChIn) {
        let mut routes = self.routes.lock().unwrap();
        match routes.entry(ch).or_insert_with(|| Route::Early(Vec::new())) {
            Route::Live(tx) => {
                let _ = tx.send(item);
            }
            Route::Early(queue) => queue.push(item),
        }
    }

    fn take(&self, ch: u32) -> mpsc::UnboundedReceiver<ChIn> {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut routes = self.routes.lock().unwrap();
        if let Some(Route::Early(queue)) = routes.remove(&ch) {
            for item in queue {
                let _ = tx.send(item);
            }
        }
        if !*self.closed.borrow() {
            routes.insert(ch, Route::Live(tx));
        }
        rx
    }

    fn forget(&self, ch: u32) {
        self.routes.lock().unwrap().remove(&ch);
    }

    async fn request(&self, mut request: Value, wait: Duration) -> Result<Value, ApiError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        request["id"] = id.into();
        let (tx, rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(id, tx);
        if self.out.send(Message::Text(request.to_string().into())).is_err() {
            return Err(ApiError(json!({ "code": "session", "message": "the session is gone" })));
        }
        match tokio::time::timeout(wait, rx).await {
            Ok(Ok(Ok(ok))) => Ok(ok),
            Ok(Ok(Err(err))) => Err(ApiError(err)),
            Ok(Err(_)) => Err(ApiError(json!({ "code": "session", "message": "the session is gone" }))),
            Err(_) => {
                self.pending.lock().unwrap().remove(&id);
                Err(ApiError(json!({ "code": "timeout", "message": format!("no reply in {wait:?}") })))
            }
        }
    }

    /// A request whose reply nobody waits for (`credit`, `close`, `reset`).
    fn notify(&self, mut request: Value) {
        request["id"] = self.next_id.fetch_add(1, Ordering::Relaxed).into();
        let _ = self.out.send(Message::Text(request.to_string().into()));
    }

    fn send(&self, ch: u32, payload: &[u8]) {
        let mut bytes = Vec::with_capacity(4 + payload.len());
        bytes.extend_from_slice(&ch.to_be_bytes());
        bytes.extend_from_slice(payload);
        let _ = self.out.send(Message::Binary(bytes.into()));
    }

    fn is_closed(&self) -> bool {
        *self.closed.borrow()
    }
}

// --- One session ---

async fn session(ctx: Arc<Ctx>, conn: Arc<Conn>) {
    let n = ctx.session.fetch_add(1, Ordering::Relaxed) + 1;
    let hello = match conn.request(json!({ "op": "hello", "version": 1, "recvCredit": ctx.cfg.recv_credit }), Duration::from_secs(30)).await {
        Ok(hello) => hello,
        Err(ApiError(e)) => {
            ctx.log.rec("error", json!({ "what": format!("hello: {e}") }));
            tokio::time::sleep(Duration::from_secs(1)).await;
            return;
        }
    };
    ctx.log.rec("session", json!({ "up": true, "n": n }));
    let peer = hello["peerId"].as_str().unwrap_or_default().to_owned();
    *ctx.peer_id.lock().unwrap() = peer.clone();
    ctx.log.rec("start", json!({ "peer": peer, "browser": false }));
    let peer_file = ctx.cfg.dir.join("peers").join(format!("{}.json", ctx.cfg.name));
    let write_peer = |hint: &Value| write_json(&peer_file, &json!({ "name": ctx.cfg.name, "peer": peer, "hint": hint }));
    write_peer(&hello["hint"]);
    for (protocol, framing) in [(REL, "messages"), (LIVE, "live"), (RAW, "raw"), (ECHO, "messages")] {
        if let Err(ApiError(e)) = conn.request(json!({ "op": "register", "protocol": protocol, "framing": framing }), Duration::from_secs(30)).await {
            ctx.log.rec("error", json!({ "what": format!("register {protocol}: {e}") }));
        }
    }

    let mut events = conn.events.lock().unwrap().take().expect("one session per connection");
    let mut tasks = vec![
        tokio::spawn(rel_manager(ctx.clone(), conn.clone())),
        tokio::spawn(live_manager(ctx.clone(), conn.clone())),
        tokio::spawn(raw_manager(ctx.clone(), conn.clone())),
        tokio::spawn(flow_poller(ctx.clone())),
    ];
    if ctx.cfg.publish.is_some() {
        tasks.push(tokio::spawn(publisher(ctx.clone(), conn.clone())));
    }
    for stream in ctx.cfg.subscribe.clone() {
        tasks.push(tokio::spawn(subscriber(ctx.clone(), conn.clone(), stream)));
    }
    tasks.push(tokio::spawn(finish(ctx.clone(), conn.clone())));
    let churn = async {
        match ctx.cfg.churn_every_secs {
            Some(every) => tokio::time::sleep(Duration::from_secs(ctx.rand(every / 2, every * 3 / 2))).await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(churn);
    let mut closed = conn.closed.clone();
    loop {
        tokio::select! {
            event = events.recv() => match event {
                Some(event) if event["ev"] == "incoming" => {
                    let (ch, protocol) = (event["ch"].as_u64().unwrap_or(0) as u32, event["protocol"].as_str().unwrap_or_default().to_owned());
                    let from = event["peer"].as_str().unwrap_or_default().to_owned();
                    tokio::spawn(incoming(ctx.clone(), conn.clone(), n, ch, protocol, from));
                }
                Some(event) if event["ev"] == "hint" => write_peer(&event["hint"]),
                Some(_) => {}
                None => break,
            },
            _ = closed.changed() => break,
            () = tokio::time::sleep(Duration::from_secs(1)) => {
                if ctx.cfg.dir.join("stop").exists() {
                    break;
                }
            }
            () = &mut churn, if !ctx.stopped() => {
                ctx.log.rec("session", json!({ "up": false, "reason": "churn" }));
                // Dropping our sender ends the writer, which closes the WebSocket.
                let _ = conn.out.send(Message::Close(None));
                let _ = closed.changed().await;
                break;
            }
        }
    }
    if !ctx.cfg.dir.join("stop").exists() {
        ctx.log.rec("session", json!({ "up": false, "reason": "closed" }));
    }
    for task in tasks {
        task.abort();
    }
    // Channel tasks end by themselves: their receivers close with the session.
}

fn pick_peer(ctx: &Ctx, exclude: &[String]) -> Option<PeerInfo> {
    let mut peers: Vec<PeerInfo> = peers(&ctx.cfg.dir).into_iter().filter(|p| p.name != ctx.cfg.name && !exclude.contains(&p.name)).collect();
    if peers.is_empty() {
        return None;
    }
    let i = ctx.rand(0, peers.len() as u64) as usize;
    Some(peers.swap_remove(i))
}

async fn open(ctx: &Ctx, conn: &Conn, kind: &str, protocol: &str, framing: &str, to: &PeerInfo) -> Option<u32> {
    let mut request = json!({ "op": "open", "peer": to.peer, "protocol": protocol, "framing": framing });
    if let Some(hint) = &to.hint {
        request["hint"] = hint.clone().into();
    }
    let started = now_ms();
    match conn.request(request, Duration::from_secs(120)).await {
        Ok(ok) => {
            ctx.log.rec("opened", json!({ "kind": kind, "to": to.name, "ms": now_ms() - started }));
            ok["ch"].as_u64().map(|ch| ch as u32)
        }
        Err(ApiError(e)) => {
            ctx.log.rec("open_failed", json!({ "kind": kind, "to": to.name, "error": e }));
            None
        }
    }
}

/// Keeps `rel_channels` reliable channels open to random peers, each for a while.
async fn rel_manager(ctx: Arc<Ctx>, conn: Arc<Conn>) {
    let active = Arc::new(AtomicUsize::new(0));
    while !conn.is_closed() && !ctx.stopped() {
        if active.load(Ordering::Relaxed) < ctx.cfg.rel_channels
            && let Some(to) = pick_peer(&ctx, &[])
        {
            {
                active.fetch_add(1, Ordering::Relaxed);
                let (ctx, conn, active) = (ctx.clone(), conn.clone(), active.clone());
                tokio::spawn(async move {
                    if let Some(ch) = open(&ctx, &conn, "rel", REL, "messages", &to).await {
                        let session = ctx.session.load(Ordering::Relaxed);
                        let lifetime = Duration::from_secs(ctx.rand(30, 300));
                        Chan::new(ctx.clone(), conn.clone(), session, ch, "rel", to.name.clone(), to.peer.clone(), true).rel(Some(lifetime)).await;
                    } else {
                        tokio::time::sleep(Duration::from_secs(5)).await;
                    }
                    active.fetch_sub(1, Ordering::Relaxed);
                });
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn live_manager(ctx: Arc<Ctx>, conn: Arc<Conn>) {
    let active = Arc::new(AtomicUsize::new(0));
    while !conn.is_closed() && !ctx.stopped() {
        if active.load(Ordering::Relaxed) < ctx.cfg.live_peers
            && let Some(to) = pick_peer(&ctx, &[])
        {
            {
                active.fetch_add(1, Ordering::Relaxed);
                let (ctx, conn, active) = (ctx.clone(), conn.clone(), active.clone());
                tokio::spawn(async move {
                    if let Some(ch) = open(&ctx, &conn, "live", LIVE, "live", &to).await {
                        let session = ctx.session.load(Ordering::Relaxed);
                        let lifetime = Duration::from_secs(ctx.rand(60, 400));
                        Chan::new(ctx.clone(), conn.clone(), session, ch, "live", to.name.clone(), to.peer.clone(), true).live(Some(lifetime)).await;
                    } else {
                        tokio::time::sleep(Duration::from_secs(5)).await;
                    }
                    active.fetch_sub(1, Ordering::Relaxed);
                });
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn raw_manager(ctx: Arc<Ctx>, conn: Arc<Conn>) {
    let Some(every) = ctx.cfg.raw_every_secs else { return };
    loop {
        tokio::time::sleep(Duration::from_secs(ctx.rand(every / 2, every * 3 / 2))).await;
        if conn.is_closed() || ctx.stopped() {
            return;
        }
        let Some(to) = pick_peer(&ctx, &[]) else { continue };
        let (ctx, conn) = (ctx.clone(), conn.clone());
        tokio::spawn(async move {
            if let Some(ch) = open(&ctx, &conn, "raw", RAW, "raw", &to).await {
                let session = ctx.session.load(Ordering::Relaxed);
                let len = ctx.rand(1 << 20, 8 << 20);
                Chan::new(ctx.clone(), conn.clone(), session, ch, "raw", to.name.clone(), to.peer.clone(), true).raw_send(len).await;
            }
        });
    }
}

async fn incoming(ctx: Arc<Ctx>, conn: Arc<Conn>, session: u64, ch: u32, protocol: String, from: String) {
    let name = peers(&ctx.cfg.dir).into_iter().find(|p| p.peer == from).map_or_else(|| "?".to_owned(), |p| p.name);
    let kind = match protocol.as_str() {
        REL => "rel",
        LIVE => "live",
        RAW => "raw",
        ECHO => "echo",
        _ => "?",
    };
    let chan = Chan::new(ctx, conn, session, ch, kind, name, from, false);
    match kind {
        "rel" => chan.rel(None).await,
        "live" => chan.live(None).await,
        "raw" => chan.raw_recv().await,
        "echo" => chan.echo().await,
        _ => chan.conn.notify(json!({ "op": "reset", "ch": ch })),
    }
}

/// `/admin/flow` every 5 s, into the log.
async fn flow_poller(ctx: Arc<Ctx>) {
    loop {
        if let Ok(flow) = http_get(&ctx.cfg.node, "/admin/flow").await {
            ctx.log.rec("flow", json!({ "flow": flow }));
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

/// A plain HTTP/1.0 GET of a JSON document from the node's admin API.
pub async fn http_get(addr: &str, path: &str) -> Result<Value, String> {
    let fetch = async {
        let mut stream = tokio::net::TcpStream::connect(addr).await.map_err(|e| e.to_string())?;
        stream.write_all(format!("GET {path} HTTP/1.0\r\nHost: {addr}\r\n\r\n").as_bytes()).await.map_err(|e| e.to_string())?;
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.map_err(|e| e.to_string())?;
        let body = response.windows(4).position(|w| w == b"\r\n\r\n").map(|i| &response[i + 4..]).ok_or("no body")?;
        serde_json::from_slice(body).map_err(|e| e.to_string())
    };
    tokio::time::timeout(Duration::from_secs(5), fetch).await.map_err(|_| "timed out".to_owned())?
}

async fn publisher(ctx: Arc<Ctx>, conn: Arc<Conn>) {
    let mirrors = ctx.cfg.publish.as_ref().and_then(|p| p.mirrors);
    while !conn.is_closed() && !ctx.stopped() {
        let mut request = json!({ "op": "publish" });
        if let Some(m) = mirrors {
            request["mirrors"] = m.into();
        }
        match conn.request(request, Duration::from_secs(120)).await {
            Ok(ok) => {
                let ch = ok["ch"].as_u64().unwrap_or(0) as u32;
                let ticket = ok["ticket"].as_str().unwrap_or_default().to_owned();
                let session = ctx.session.load(Ordering::Relaxed);
                let chan = Chan::new(ctx.clone(), conn.clone(), session, ch, "pub", ctx.cfg.name.clone(), String::new(), true);
                chan.publish(ticket).await;
            }
            Err(ApiError(e)) => ctx.log.rec("open_failed", json!({ "kind": "pub", "to": "", "error": e })),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

/// Listens to `stream`'s publication, rejoining when it ends, and leaving now and then.
async fn subscriber(ctx: Arc<Ctx>, conn: Arc<Conn>, stream: String) {
    let ticket_file = ctx.cfg.dir.join("tickets").join(format!("{stream}.json"));
    while !conn.is_closed() && !ctx.stopped() {
        let ticket = std::fs::read(&ticket_file).ok().and_then(|b| serde_json::from_slice::<Value>(&b).ok()).and_then(|v| v["ticket"].as_str().map(str::to_owned));
        let Some(ticket) = ticket else {
            tokio::time::sleep(Duration::from_secs(2)).await;
            continue;
        };
        match conn.request(json!({ "op": "subscribe", "ticket": ticket }), Duration::from_secs(120)).await {
            Ok(ok) => {
                let ch = ok["ch"].as_u64().unwrap_or(0) as u32;
                let session = ctx.session.load(Ordering::Relaxed);
                let lifetime = Duration::from_secs(ctx.rand(60, 300));
                Chan::new(ctx.clone(), conn.clone(), session, ch, "sub", stream.clone(), String::new(), true).subscription(Some(lifetime)).await;
            }
            Err(ApiError(e)) => ctx.log.rec("open_failed", json!({ "kind": "sub", "to": stream, "error": e })),
        }
        tokio::time::sleep(Duration::from_secs(ctx.rand(5, 20))).await;
    }
}

/// After the drain: the mesh check, then the agent is done.
async fn finish(ctx: Arc<Ctx>, conn: Arc<Conn>) {
    tokio::time::sleep(Duration::from_millis(ctx.cfg.drain_until.saturating_sub(now_ms()))).await;
    if ctx.mesh_done.load(Ordering::Relaxed) {
        return; // done in an earlier session
    }
    ctx.log.rec("phase", json!({ "name": "mesh" }));
    let session = ctx.session.load(Ordering::Relaxed);
    let all = peers(&ctx.cfg.dir);
    for name in ctx.cfg.mesh.clone() {
        let started = now_ms();
        let Some(to) = all.iter().find(|p| p.name == name) else {
            ctx.log.rec("mesh", json!({ "to": name, "ok": false, "ms": 0, "error": "no peers file" }));
            continue;
        };
        let outcome = match open(&ctx, &conn, "echo", ECHO, "messages", to).await {
            Some(ch) => Chan::new(ctx.clone(), conn.clone(), session, ch, "echo", name.clone(), to.peer.clone(), true).echo_check().await,
            None => Err("open failed".to_owned()),
        };
        let ms = now_ms() - started;
        match outcome {
            Ok(()) => ctx.log.rec("mesh", json!({ "to": name, "ok": true, "ms": ms })),
            Err(e) => ctx.log.rec("mesh", json!({ "to": name, "ok": false, "ms": ms, "error": e })),
        }
    }
    // The channels should all be gone by now; the oracle checks this last sample.
    tokio::time::sleep(Duration::from_secs(10)).await;
    if let Ok(flow) = http_get(&ctx.cfg.node, "/admin/flow").await {
        ctx.log.rec("flow", json!({ "flow": flow, "last": true }));
    }
    ctx.mesh_done.store(true, Ordering::Relaxed);
    ctx.log.rec("phase", json!({ "name": "done" }));
}

// --- One channel ---

struct Chan {
    ctx: Arc<Ctx>,
    conn: Arc<Conn>,
    ch: u32,
    /// `<session>:<ch>`, unique within the agent's log.
    chan: String,
    kind: &'static str,
    to: String,
    rx: mpsc::UnboundedReceiver<ChIn>,
    credit: u64,
    /// Frames read, not yet returned as receive credit.
    owed: u64,
    send_uid: u64,
    recv_uid: Option<u64>,
    sent: u64,
    received: u64,
}

/// What happened while waiting.
enum Got {
    Data(Vec<u8>),
    Ev(Value),
    /// Send credit came: loops that wait for it look again.
    Credit,
    /// The session is gone.
    Lost,
}

impl Chan {
    #[allow(clippy::too_many_arguments)]
    fn new(ctx: Arc<Ctx>, conn: Arc<Conn>, session: u64, ch: u32, kind: &'static str, to: String, peer: String, out: bool) -> Chan {
        let rx = conn.take(ch);
        let send_uid = ctx.uid();
        let chan = format!("{session}:{ch}");
        let uid = (!matches!(kind, "sub" | "pub")).then(|| wire::hex(send_uid));
        ctx.log.rec("open", json!({ "kind": kind, "chan": chan, "uid": uid, "peer": peer, "to": to, "out": out }));
        Chan { ctx, conn, ch, chan, kind, to, rx, credit: 0, owed: 0, send_uid, recv_uid: None, sent: 0, received: 0 }
    }

    /// The next data, event or credit (counted in `credit`).
    async fn next(&mut self) -> Got {
        match self.rx.recv().await {
            Some(ChIn::Data(data)) => Got::Data(data),
            Some(ChIn::Ev(ev)) if ev["ev"] == "credit" => {
                self.credit += ev["messages"].as_u64().unwrap_or(0);
                Got::Credit
            }
            Some(ChIn::Ev(ev)) => {
                match ev["ev"].as_str() {
                    Some(state @ ("stalled" | "resumed")) => self.ctx.log.rec(state, json!({ "chan": self.chan, "uids": self.uids() })),
                    Some("gap") => self.ctx.log.rec("gap", json!({ "chan": self.chan, "kind": self.kind, "uid": self.recv_uid.map(wire::hex), "stream": self.stream(), "lost": ev["lost"] })),
                    _ => {}
                }
                Got::Ev(ev)
            }
            None => Got::Lost,
        }
    }

    fn stream(&self) -> Option<&str> {
        (self.kind == "sub").then_some(self.to.as_str())
    }

    fn uids(&self) -> Value {
        json!({ "send": (self.kind != "sub").then(|| wire::hex(self.send_uid)), "recv": self.recv_uid.map(wire::hex) })
    }

    /// Returns receive credit for one frame `len` bytes long, after reading it as slowly as configured.
    async fn read_one(&mut self, len: usize) {
        if !self.ctx.cfg.recv_credit || self.kind == "sub" {
            return;
        }
        // Slow while the run lasts; the drain must be able to finish.
        if let Some(rate) = self.ctx.cfg.slow_rate.filter(|_| !self.ctx.stopped()) {
            // At most 5 s a message, so a big one can't hold the reader past the run's end.
            tokio::time::sleep(Duration::from_millis((len as u64 * 1000 / rate.max(1)).min(5_000))).await;
        }
        self.owed += 1;
        if self.owed >= 8 || self.rx.is_empty() {
            self.conn.notify(json!({ "op": "credit", "ch": self.ch, "messages": self.owed }));
            self.owed = 0;
        }
    }

    fn end(&self, error: &Value) {
        self.ctx.log.rec("end", json!({ "chan": self.chan, "kind": self.kind, "to": self.to, "uids": self.uids(), "error": error, "sent": self.sent, "received": self.received }));
        self.conn.forget(self.ch);
    }

    fn lost(&self) {
        self.end(&json!({ "code": "session", "message": "the WebSocket session ended" }));
    }

    /// Checks a message and records it.
    fn on_message(&mut self, data: &[u8]) {
        match Header::parse(data) {
            Some((header, payload)) => {
                self.recv_uid = Some(header.uid);
                self.received += 1;
                let ok = header.matches(payload);
                self.ctx.log.rec("recv", json!({ "chan": self.chan, "uid": wire::hex(header.uid), "seq": header.seq, "len": payload.len().saturating_sub(8), "ok": ok, "lat": now_ms().saturating_sub(header.ts) }));
            }
            None => self.ctx.log.rec("recv", json!({ "chan": self.chan, "uid": null, "seq": null, "len": data.len(), "ok": false, "lat": 0 })),
        }
    }

    fn send_message(&mut self, payload: &[u8]) {
        let message = Header { uid: self.send_uid, seq: self.sent, ts: now_ms() }.build(payload);
        self.conn.send(self.ch, &message);
        self.credit -= 1;
        self.ctx.log.rec("send", json!({ "chan": self.chan, "uid": wire::hex(self.send_uid), "seq": self.sent, "len": payload.len() }));
        self.sent += 1;
    }

    /// Mostly small messages, some large, a few up to 16 MiB.
    fn message_size(&self) -> usize {
        let roll = self.ctx.rand(0, 1000);
        (match roll {
            0 => self.ctx.rand(1 << 20, 16 << 20),
            1..=20 => self.ctx.rand(64 << 10, 1 << 20),
            21..=270 => self.ctx.rand(2 << 10, 64 << 10),
            _ => self.ctx.rand(16, 2 << 10),
        }) as usize
    }

    /// Reliable channel: both sides send their own numbered messages. The opener closes after
    /// `lifetime`; the acceptor closes once the opener has.
    async fn rel(mut self, lifetime: Option<Duration>) {
        let deadline = lifetime.map(|l| tokio::time::Instant::now() + l);
        let mut sending = true;
        let mut closing = false;
        let mut next_send = tokio::time::Instant::now();
        let mut burst = 0u32;
        let mut stop = self.ctx.stop.clone();
        loop {
            let ready = sending && self.credit > 0;
            tokio::select! {
                got = self.next() => match got {
                    Got::Data(data) => {
                        self.on_message(&data);
                        self.read_one(data.len()).await;
                    }
                    Got::Ev(ev) => match ev["ev"].as_str() {
                        Some("eof") if !closing => {
                            sending = false;
                            closing = true;
                            self.conn.notify(json!({ "op": "close", "ch": self.ch }));
                        }
                        Some("closed") => {
                            self.end(&ev["error"]);
                            return;
                        }
                        _ => {}
                    },
                    Got::Credit => {}
                    Got::Lost => return self.lost(),
                },
                () = tokio::time::sleep_until(next_send), if ready => {
                    let size = self.message_size();
                    let payload = self.ctx.rng.lock().unwrap().bytes(size);
                    self.send_message(&payload);
                    if burst > 0 {
                        burst -= 1;
                    } else if self.ctx.rand(0, 100) < 2 {
                        burst = 20; // fills the window
                    }
                    // ponytail: paced so 25 nodes fit 4 cores; heavier load is the soak's to try.
                    let pause = if burst > 0 { 0 } else { self.ctx.rand(200, 1500) };
                    next_send = tokio::time::Instant::now() + Duration::from_millis(pause);
                }
                () = async { match deadline { Some(d) => tokio::time::sleep_until(d).await, None => std::future::pending().await } }, if !closing => {
                    sending = false;
                    closing = true;
                    self.conn.notify(json!({ "op": "close", "ch": self.ch }));
                }
                _ = stop.changed(), if !closing && *stop.borrow() => {
                    sending = false;
                    closing = true;
                    self.conn.notify(json!({ "op": "close", "ch": self.ch }));
                }
            }
        }
    }

    /// Live channel: the opener sends 50 small frames a second, dropped when the peer is behind.
    async fn live(mut self, lifetime: Option<Duration>) {
        let deadline = lifetime.map(|l| tokio::time::Instant::now() + l);
        let sending = lifetime.is_some();
        let mut closing = false;
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        let mut stop = self.ctx.stop.clone();
        loop {
            tokio::select! {
                got = self.next() => match got {
                    Got::Data(data) => {
                        self.on_message(&data);
                        self.read_one(data.len()).await;
                    }
                    Got::Ev(ev) => match ev["ev"].as_str() {
                        Some("eof") if !closing => {
                            closing = true;
                            self.conn.notify(json!({ "op": "close", "ch": self.ch }));
                        }
                        Some("closed") => {
                            self.end(&ev["error"]);
                            return;
                        }
                        _ => {}
                    },
                    Got::Credit => {}
                    Got::Lost => return self.lost(),
                },
                _ = tick.tick(), if sending && !closing && self.credit > 0 => {
                    let payload = self.ctx.rng.lock().unwrap().bytes(200);
                    self.send_message(&payload);
                }
                () = async { match deadline { Some(d) => tokio::time::sleep_until(d).await, None => std::future::pending().await } }, if !closing => {
                    closing = true;
                    self.conn.notify(json!({ "op": "close", "ch": self.ch }));
                }
                _ = stop.changed(), if !closing && *stop.borrow() => {
                    closing = true;
                    self.conn.notify(json!({ "op": "close", "ch": self.ch }));
                }
            }
        }
    }

    /// Raw stream out: `uid | len | bytes | sha256`, then close.
    async fn raw_send(mut self, len: u64) {
        let blob = self.ctx.rng.lock().unwrap().bytes(len as usize);
        let mut stream = Vec::with_capacity(blob.len() + 48);
        stream.extend_from_slice(&self.send_uid.to_be_bytes());
        stream.extend_from_slice(&len.to_be_bytes());
        stream.extend_from_slice(&blob);
        stream.extend_from_slice(&wire::sha256(&blob));
        let mut chunks: VecDeque<&[u8]> = stream.chunks(64 << 10).collect();
        let mut closing = false;
        loop {
            if !closing && chunks.is_empty() {
                closing = true;
                self.ctx.log.rec("send", json!({ "chan": self.chan, "uid": wire::hex(self.send_uid), "seq": 0, "len": len }));
                self.conn.notify(json!({ "op": "close", "ch": self.ch }));
            }
            while self.credit > 0 && !chunks.is_empty() {
                let chunk = chunks.pop_front().unwrap();
                self.conn.send(self.ch, chunk);
                self.credit -= 1;
                self.sent += 1;
            }
            match self.next().await {
                Got::Data(data) => self.read_one(data.len()).await,
                Got::Ev(ev) if ev["ev"] == "closed" => return self.end(&ev["error"]),
                Got::Ev(_) => {}
                Got::Credit => {}
                Got::Lost => return self.lost(),
            }
        }
    }

    /// Raw stream in: reassembles the blob and checks it at EOF.
    async fn raw_recv(mut self) {
        let mut buf = Vec::new();
        loop {
            match self.next().await {
                Got::Data(data) => {
                    buf.extend_from_slice(&data);
                    self.received += 1;
                    self.read_one(data.len()).await;
                }
                Got::Ev(ev) => match ev["ev"].as_str() {
                    Some("eof") => {
                        let (ok, uid, len) = check_blob(&buf);
                        self.recv_uid = uid;
                        self.ctx.log.rec("raw_done", json!({ "chan": self.chan, "uid": uid.map(wire::hex), "ok": ok, "len": len, "bytes": buf.len() }));
                        self.conn.notify(json!({ "op": "close", "ch": self.ch }));
                    }
                    Some("closed") => {
                        if self.recv_uid.is_none() && buf.len() >= 8 {
                            self.recv_uid = Some(u64::from_be_bytes(buf[..8].try_into().unwrap()));
                        }
                        return self.end(&ev["error"]);
                    }
                    _ => {}
                },
                Got::Credit => {}
                Got::Lost => return self.lost(),
            }
        }
    }

    /// Echoes every message back (the mesh check's far end).
    async fn echo(mut self) {
        let mut backlog: VecDeque<Vec<u8>> = VecDeque::new();
        let mut closing = false;
        loop {
            while self.credit > 0 && !backlog.is_empty() {
                let message = backlog.pop_front().unwrap();
                self.conn.send(self.ch, &message);
                self.credit -= 1;
            }
            if closing && backlog.is_empty() {
                self.conn.notify(json!({ "op": "close", "ch": self.ch }));
                closing = false;
            }
            match self.next().await {
                Got::Data(data) => {
                    self.read_one(data.len()).await;
                    backlog.push_back(data);
                }
                Got::Ev(ev) => match ev["ev"].as_str() {
                    Some("eof") => closing = true,
                    Some("closed") => return self.end(&ev["error"]),
                    _ => {}
                },
                Got::Credit => {}
                Got::Lost => return self.lost(),
            }
        }
    }

    /// Sends 16 × 64 KiB and expects them back unchanged within 2 minutes.
    async fn echo_check(mut self) -> Result<(), String> {
        let check = async {
            let mut sent = Vec::new();
            let mut back = 0;
            while back < 16 {
                while self.credit > 0 && sent.len() < 16 {
                    let payload = self.ctx.rng.lock().unwrap().bytes(64 << 10);
                    let message = Header { uid: self.send_uid, seq: sent.len() as u64, ts: now_ms() }.build(&payload);
                    self.conn.send(self.ch, &message);
                    self.credit -= 1;
                    sent.push(message);
                }
                match self.next().await {
                    Got::Data(data) => {
                        self.read_one(data.len()).await;
                        if sent.get(back) != Some(&data) {
                            return Err(format!("echo {back} differs"));
                        }
                        back += 1;
                    }
                    Got::Ev(ev) if ev["ev"] == "closed" => return Err(format!("closed: {}", ev["error"])),
                    Got::Ev(_) | Got::Credit => {}
                    Got::Lost => return Err("session lost".to_owned()),
                }
            }
            Ok(())
        };
        let outcome = tokio::time::timeout(Duration::from_secs(120), check).await.unwrap_or_else(|_| Err("timed out".to_owned()));
        self.conn.notify(json!({ "op": if outcome.is_ok() { "close" } else { "reset" }, "ch": self.ch }));
        // Wait for `closed`, so the channel is gone before the last flow sample.
        let _ = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match self.next().await {
                    Got::Ev(ev) if ev["ev"] == "closed" => return,
                    Got::Lost => return,
                    _ => {}
                }
            }
        })
        .await;
        self.conn.forget(self.ch);
        outcome
    }

    /// Publishes 25 frames a second, with a header, until the run ends.
    async fn publish(mut self, ticket: String) {
        let tickets = self.ctx.cfg.dir.join("tickets").join(format!("{}.json", self.ctx.cfg.name));
        // The header first, so every subscriber gets it before any frame.
        let header = format!("HDR:{}:{}", self.ctx.cfg.name, wire::hex(self.send_uid));
        let set = self.conn.request(json!({ "op": "set_header", "ch": self.ch, "header": data_encoding::BASE64.encode(header.as_bytes()) }), Duration::from_secs(30)).await;
        if let Err(ApiError(e)) = set {
            self.ctx.log.rec("error", json!({ "what": format!("set_header: {e}") }));
        }
        write_json(&tickets, &json!({ "ticket": ticket }));
        self.ctx.log.rec("pub", json!({ "chan": self.chan, "uid": wire::hex(self.send_uid), "ticket": ticket }));
        let mut tick = tokio::time::interval(Duration::from_millis(40));
        let mut stop = self.ctx.stop.clone();
        let mut closing = false;
        loop {
            tokio::select! {
                got = self.next() => match got {
                    Got::Ev(ev) => match ev["ev"].as_str() {
                        Some("ticket") => {
                            write_json(&tickets, &json!({ "ticket": ev["ticket"] }));
                            self.ctx.log.rec("pub", json!({ "chan": self.chan, "uid": wire::hex(self.send_uid), "ticket": ev["ticket"] }));
                        }
                        Some(e @ ("subscribed" | "unsubscribed")) => self.ctx.log.rec(e, json!({ "chan": self.chan, "peer": ev["peer"] })),
                        Some("closed") => return self.end(&ev["error"]),
                        _ => {}
                    },
                    Got::Data(_) => {}
                    Got::Credit => {}
                    Got::Lost => return self.lost(),
                },
                _ = tick.tick(), if !closing && self.credit > 0 => {
                    let payload = self.ctx.rng.lock().unwrap().bytes(512);
                    self.send_message(&payload);
                }
                _ = stop.changed(), if !closing && *stop.borrow() => {
                    closing = true;
                    self.conn.notify(json!({ "op": "close", "ch": self.ch }));
                }
            }
        }
    }

    /// Listens until `lifetime` is up (then leaves), the stream ends, or the run does.
    async fn subscription(mut self, lifetime: Option<Duration>) {
        let deadline = lifetime.map(|l| tokio::time::Instant::now() + l);
        let mut header_next = false;
        let mut stop = self.ctx.stop.clone();
        let mut leaving = false;
        loop {
            tokio::select! {
                got = self.next() => match got {
                    Got::Data(data) => {
                        let stream = self.to.clone();
                        if header_next {
                            header_next = false;
                            let ok = data.starts_with(format!("HDR:{stream}:").as_bytes());
                            self.ctx.log.rec("frame", json!({ "chan": self.chan, "stream": stream, "header": true, "ok": ok, "seq": null, "lat": 0 }));
                            continue;
                        }
                        match Header::parse(&data) {
                            Some((header, payload)) => {
                                self.recv_uid = Some(header.uid);
                                self.received += 1;
                                let ok = header.matches(payload);
                                self.ctx.log.rec("frame", json!({ "chan": self.chan, "stream": stream, "header": false, "ok": ok, "uid": wire::hex(header.uid), "seq": header.seq, "lat": now_ms().saturating_sub(header.ts) }));
                            }
                            None => self.ctx.log.rec("frame", json!({ "chan": self.chan, "stream": stream, "header": false, "ok": false, "seq": null, "lat": 0 })),
                        }
                    }
                    Got::Ev(ev) => match ev["ev"].as_str() {
                        Some("header") => {
                            header_next = true;
                            self.ctx.log.rec("header", json!({ "chan": self.chan, "stream": self.to }));
                        }
                        Some("closed") => return self.end(&ev["error"]),
                        _ => {}
                    },
                    Got::Credit => {}
                    Got::Lost => return self.lost(),
                },
                () = async { match deadline { Some(d) => tokio::time::sleep_until(d).await, None => std::future::pending().await } }, if !leaving => {
                    leaving = true;
                    self.conn.notify(json!({ "op": "reset", "ch": self.ch }));
                }
                _ = stop.changed(), if !leaving && *stop.borrow() => {
                    leaving = true;
                    self.conn.notify(json!({ "op": "reset", "ch": self.ch }));
                }
            }
        }
    }
}

/// `uid | len | bytes | sha256`: whether it's whole and intact, its uid and its declared length.
fn check_blob(buf: &[u8]) -> (bool, Option<u64>, Option<u64>) {
    if buf.len() < 16 {
        return (false, None, None);
    }
    let uid = u64::from_be_bytes(buf[..8].try_into().unwrap());
    let len = u64::from_be_bytes(buf[8..16].try_into().unwrap());
    let ok = buf.len() as u64 == 16 + len + 32 && {
        let (blob, hash) = buf[16..].split_at(len as usize);
        wire::sha256(blob) == hash
    };
    (ok, Some(uid), Some(len))
}
