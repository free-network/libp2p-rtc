//! One WebSocket client: requests, events, and its protocols and channels (PROTOCOL.md).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use axum::body::Bytes;
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use futures::{AsyncReadExt, AsyncWriteExt, SinkExt, StreamExt};
use libp2p_rtc::{
    Channel, ChannelState, CloseReason, Error, Frame, Node, PeerId, PublishOptions, Publication, RawStream, Subscription, Ticket, TorPolicy,
    MAX_MESSAGE, WINDOW, WINDOW_BYTES,
};
use serde::Serialize;
use serde_json::{json, Value};
use tokio::sync::{mpsc, Semaphore};
use tokio::task::AbortHandle;

use crate::App;

/// Frames queued towards the client; when it reads slowly, channels stop reading their streams.
const OUT_QUEUE: usize = 64;
const RAW_CHUNK: usize = 64 * 1024;
/// How long we wait for the app's `Close` after sending ours.
const CLOSE_REPLY: std::time::Duration = std::time::Duration::from_secs(2);

#[derive(Debug, Clone, Serialize)]
struct ApiError {
    code: &'static str,
    message: String,
}

fn api_error(code: &'static str, message: impl ToString) -> ApiError {
    ApiError { code, message: message.to_string() }
}

impl From<Error> for ApiError {
    fn from(e: Error) -> Self {
        let code = match &e {
            Error::UnsupportedProtocol(_) => "unsupported_protocol",
            Error::ProtocolTaken(_) => "protocol_taken",
            Error::BadProtocol(_) => "bad_request",
            Error::Dial(..) => "dial_failed",
            Error::NotFound(_) => "not_found",
            Error::BadHint(_) => "bad_hint",
            Error::OpenChannel(_) => "open_failed",
            Error::BadTicket(_) => "bad_ticket",
            Error::Replicate(_) => "replicate_failed",
            Error::BadTopic(_) | Error::BadDomain(_) => "bad_request",
            Error::Publish(_) => "publish_failed",
            Error::Channel(reason) => return reason.clone().into(),
            Error::Shutdown => "shutdown",
            _ => "internal",
        };
        api_error(code, e)
    }
}

impl From<CloseReason> for ApiError {
    fn from(reason: CloseReason) -> Self {
        let code = match reason {
            CloseReason::Reset => "reset",
            CloseReason::ResumeTimeout => "resume_timeout",
            CloseReason::Protocol(_) => "protocol_error",
            CloseReason::Closed => "closed",
            CloseReason::PeerShutdown { restarting: false } => "peer_shutdown",
            CloseReason::PeerShutdown { restarting: true } => "peer_restarting",
        };
        api_error(code, reason)
    }
}

/// Which of a session's identities: the node's own, or the session's onion-only one (v2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum As {
    Regular,
    Onion,
}

impl As {
    fn name(self) -> &'static str {
        match self {
            As::Regular => "regular",
            As::Onion => "onion",
        }
    }
}

/// The node's own identity, as this session uses it.
struct Regular {
    node: Node,
    /// `Never` when the session asked for the regular identity without Tor, else `Auto`.
    policy: TorPolicy,
}

/// A v2 session's own onion-only node: an ephemeral peer id and onion address, for as long as
/// the session lasts.
struct Onion {
    node: Node,
    tor: libp2p_rtc::Tor,
    nickname: String,
}

impl Onion {
    async fn start(app: &App) -> Result<Onion, ApiError> {
        let tor = app.tor.isolated();
        let mut id = [0u8; 8];
        getrandom::fill(&mut id).map_err(|e| api_error("internal", e))?;
        let nickname = format!("session-{}", id.iter().map(|b| format!("{b:02x}")).collect::<String>());
        let onion = libp2p_rtc::OnionConfig { nickname: nickname.clone(), tor: Some(tor.clone()), ..libp2p_rtc::OnionConfig::in_dir(&app.tor_dir) };
        let (node, mut events) = Node::start(libp2p_rtc::Config::onion_only(libp2p_rtc::Keypair::generate_ed25519(), onion)).await?;
        tokio::spawn(async move { while events.recv().await.is_some() {} });
        Ok(Onion { node, tor, nickname })
    }

    /// Stops the node and its onion service, and forgets the service's key: the address is
    /// this session's alone.
    async fn stop(self, tor_dir: std::path::PathBuf) {
        self.node.shutdown().await;
        self.tor.stop_service(&self.nickname);
        // ponytail: Arti winds the service down in the background; give it a moment before
        // deleting what it may still write.
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        let state = tor_dir.join("state");
        for path in [state.join("keystore/hss").join(&self.nickname), state.join("hss").join(&self.nickname)] {
            if let Err(e) = std::fs::remove_dir_all(&path) {
                tracing::debug!(path = %path.display(), error = %e, "removing an ephemeral onion service's files failed");
            }
        }
        let _ = std::fs::remove_file(state.join("hss").join(format!("{}.lock", self.nickname)));
    }
}

/// How a channel's frames map to the stream (PROTOCOL.md, "Model").
#[derive(Clone, Copy, PartialEq, Eq)]
enum Framing {
    Messages,
    /// Messages, but sending never waits: the oldest unsent are dropped when the peer is behind.
    Live,
    Raw,
}

enum Opened {
    /// `true`: live framing.
    Messages(Channel, bool),
    Raw(RawStream),
    /// Send-only: a stream we publish through relays.
    Publication(Publication),
    /// Receive-only: a stream we listen to.
    Subscription(Subscription, PeerId),
}

/// What tasks report back to the session loop.
enum Ctl {
    Reply { id: Value, result: Result<Value, ApiError> },
    Opened { id: Value, protocol: String, purpose: Option<String>, ident: As, opened: Result<Opened, ApiError> },
    Incoming { protocol: String, purpose: Option<String>, ident: As, opened: Opened },
    Credit { ch: u32, n: usize },
    /// The user's answer to this session's `ui` challenge (v3).
    Decision(crate::auth::Decision),
    /// A message channel finished.
    Gone { ch: u32, error: Option<ApiError> },
    RawRead { ch: u32, error: Option<ApiError> },
    RawWritten { ch: u32, error: Option<ApiError> },
}

enum WriteCmd {
    Data(Bytes),
    /// Publications only: `set_header`.
    Header(Vec<u8>),
    Close,
    Reset,
}

struct ChanEntry {
    tx: mpsc::Sender<WriteCmd>,
    credit: usize,
    /// Frames the client will take (`recvCredit` sessions); `None` where the node sends freely.
    recv: Option<Arc<Semaphore>>,
    reader: AbortHandle,
    /// Raw streams: whether reading and writing are done.
    raw: Option<(bool, bool)>,
    publication: bool,
    _open: OpenChannel,
    /// The app's `purpose` for the channel, shown on the peer's connections.
    _purpose: Option<libp2p_rtc::Tag>,
}

/// Channels open across all sessions; auto-update restarts only when there are none.
pub static OPEN_CHANNELS: AtomicUsize = AtomicUsize::new(0);

/// Counts its channel in [`OPEN_CHANNELS`] while it lives.
struct OpenChannel;

impl OpenChannel {
    fn new() -> Self {
        OPEN_CHANNELS.fetch_add(1, Ordering::Relaxed);
        OpenChannel
    }
}

impl Drop for OpenChannel {
    fn drop(&mut self) {
        OPEN_CHANNELS.fetch_sub(1, Ordering::Relaxed);
    }
}

/// What `GET /admin/flow` shows of a session; registered in [`App::session_gauges`] while it lives.
pub struct SessionGauges {
    version: u8,
    recv_credit: AtomicBool,
    out: mpsc::WeakSender<Message>,
    /// A v2 session's onion-only node: its channels aren't the main node's.
    onion: std::sync::Mutex<Option<Node>>,
}

impl SessionGauges {
    pub fn json(&self) -> Value {
        // What waits for the WebSocket: bounded by OUT_QUEUE.
        let out_queued = self.out.upgrade().map_or(0, |out| OUT_QUEUE - out.capacity());
        let onion = self.onion.lock().expect("gauges lock poisoned").as_ref().map(Node::flow);
        json!({
            "version": self.version,
            "recvCredit": self.recv_credit.load(Ordering::Relaxed),
            "outQueued": out_queued,
            "outQueue": OUT_QUEUE,
            "onion": onion,
        })
    }
}

/// Who connected, as the WebSocket request said.
pub struct Client {
    /// The page's `Origin`; `None` for native programs.
    pub origin: Option<String>,
    /// `?token=`, which v3 treats like `auth.token`.
    pub query_token: Option<String>,
    /// The `Host` the client reached us at, for links back to the node (the approval page).
    pub host: String,
}

/// A v3 session between its challenge and its authorization: the identities it asked for.
struct Waiting {
    regular: Option<bool>,
    onion_only: bool,
    fs: Option<crate::auth::FsChallenge>,
}

struct Session {
    app: Arc<App>,
    /// Protocol version: 1, 2 or 3.
    version: u8,
    client: Client,
    /// v3: what the session may do, once authorized.
    authorized: Option<crate::auth::Authorized>,
    waiting: Option<Waiting>,
    /// Set when the session must end (e.g. the user denied it).
    closing: Option<(u16, String)>,
    /// Set by `hello`: v1 always has the regular identity and no onion one.
    regular: Option<Regular>,
    onion: Option<Onion>,
    out: mpsc::Sender<Message>,
    ctl: mpsc::UnboundedSender<Ctl>,
    channels: HashMap<u32, ChanEntry>,
    /// Per protocol, its accept tasks (one per identity).
    protocols: HashMap<String, Vec<AbortHandle>>,
    /// Per app topic, the tasks forwarding its messages (one per identity).
    topics: HashMap<String, AbortOnDrop>,
    next_ch: u32,
    hello: bool,
    /// `hello` asked for receive credit: channels send the client only what it has credit for.
    recv_credit: bool,
    gauges: Arc<SessionGauges>,
}

pub async fn run(socket: WebSocket, app: Arc<App>, version: u8, client: Client) {
    let (mut sink, mut stream) = socket.split();
    let (out, mut out_rx) = mpsc::channel::<Message>(OUT_QUEUE);
    let writer = tokio::spawn(async move {
        while let Some(message) = out_rx.recv().await {
            if sink.send(message).await.is_err() {
                return;
            }
        }
        let _ = sink.close().await;
    });
    let (ctl, mut ctl_rx) = mpsc::unbounded_channel();
    let mut stop = app.stop.clone();
    let mut hint = app.hint.clone();
    let mut revoked = app.auth.revoked.subscribe();
    let gauges = Arc::new(SessionGauges { version, recv_credit: AtomicBool::new(false), out: out.downgrade(), onion: Default::default() });
    {
        let mut registered = app.session_gauges.lock().expect("gauges lock poisoned");
        registered.retain(|g| g.strong_count() > 0);
        registered.push(Arc::downgrade(&gauges));
    }
    let mut session = Session {
        app,
        version,
        client,
        authorized: None,
        waiting: None,
        closing: None,
        regular: None,
        onion: None,
        out,
        ctl,
        channels: HashMap::new(),
        protocols: HashMap::new(),
        topics: HashMap::new(),
        next_ch: 1,
        hello: false,
        recv_credit: false,
        gauges,
    };
    let mut events: Option<tokio::sync::broadcast::Receiver<Arc<str>>> = None;

    let close: Option<(u16, String)> = loop {
        let event = async {
            match &mut events {
                Some(rx) => rx.recv().await,
                None => std::future::pending().await,
            }
        };
        let result = tokio::select! {
            message = stream.next() => match message {
                Some(Ok(Message::Text(text))) => session.on_text(text.as_str()).await,
                Some(Ok(Message::Binary(bytes))) => session.on_binary(bytes),
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => Ok(()),
                _ => break None, // closed or broken
            },
            Some(ctl) = ctl_rx.recv() => {
                session.on_ctl(ctl).await;
                Ok(())
            }
            event = event => match event {
                // Node events are about the node's own identity; v3 apps need the status scope.
                Ok(json) if session.regular.is_some() && session.may_see_status() => {
                    session.send_text(json.to_string()).await;
                    Ok(())
                }
                Ok(_) => Ok(()),
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(n, "session missed node events");
                    Ok(())
                }
                Err(_) => break Some((1001, "node stopping".into())),
            },
            _ = stop.changed() => break Some((1012, "node restarting".into())),
            Ok(()) = hint.changed() => {
                session.hint_changed().await;
                Ok(())
            }
            Ok(grant) = revoked.recv() => {
                if session.authorized.as_ref().is_some_and(|a| a.grant.as_deref() == Some(grant.as_str())) {
                    break Some((1008, "grant revoked".into()));
                }
                Ok(())
            }
        };
        if let Some(closing) = session.closing.take() {
            break Some(closing);
        }
        if events.is_none() && session.hello {
            events = Some(session.app.events.subscribe());
        }
        if let Err(why) = result {
            break Some((1008, why));
        }
    };

    session.teardown();
    if let Some(onion) = session.onion.take() {
        tokio::spawn(onion.stop(session.app.tor_dir.clone()));
    }
    if let Some((code, reason)) = close {
        let _ = session.out.send(Message::Close(Some(CloseFrame { code, reason: reason.into() }))).await;
        // The closing handshake: dropping the socket before the app's `Close` arrives could reset
        // the connection under our `Close`, and the app would never read why.
        let reply = async {
            while let Some(Ok(message)) = stream.next().await {
                if matches!(message, Message::Close(_)) {
                    return;
                }
            }
        };
        let _ = tokio::time::timeout(CLOSE_REPLY, reply).await;
    }
    drop(session);
    let _ = writer.await;
}

impl Session {
    async fn send_text(&self, text: String) {
        let _ = self.out.send(Message::Text(text.into())).await;
    }

    async fn send_json(&self, value: Value) {
        self.send_text(value.to_string()).await;
    }

    /// Requests. `Err` is a protocol violation that ends the session.
    async fn on_text(&mut self, text: &str) -> Result<(), String> {
        let request: Value = serde_json::from_str(text).map_err(|e| format!("not JSON: {e}"))?;
        let id = request.get("id").cloned().unwrap_or(Value::Null);
        let op = request.get("op").and_then(Value::as_str).unwrap_or_default();
        if !self.hello && op != "hello" {
            return Err("the first request must be hello".into());
        }
        if let Err(e) = self.request(id.clone(), op, &request).await {
            self.send_json(json!({ "id": id, "err": e })).await;
        }
        Ok(())
    }

    async fn request(&mut self, id: Value, op: &str, request: &Value) -> Result<(), ApiError> {
        let str_field = |name: &str| {
            request.get(name).and_then(Value::as_str).ok_or_else(|| api_error("bad_request", format!("missing {name}")))
        };
        let peer_field = || -> Result<PeerId, ApiError> { str_field("peer")?.parse().map_err(|e| api_error("bad_request", e)) };
        let hint = match request.get("hint") {
            None | Some(Value::Null) => None,
            Some(Value::String(hint)) => Some(hint.clone()),
            Some(_) => return Err(api_error("bad_request", "hint must be a string")),
        };
        let framing = match request.get("framing").and_then(Value::as_str) {
            None | Some("messages") => Framing::Messages,
            Some("live") => Framing::Live,
            Some("raw") => Framing::Raw,
            Some(other) => return Err(api_error("bad_request", format!("unknown framing {other}"))),
        };
        if self.version >= 3 && self.authorized.is_none() && op != "hello" && op != "auth" {
            return Err(api_error("unauthorized", "authenticate first (PROTOCOL.md, Version 3)"));
        }
        let node = self.app.node.clone();
        let ctl = self.ctl.clone();
        match op {
            "hello" => {
                if request.get("version").and_then(Value::as_u64) != Some(u64::from(self.version)) {
                    return Err(api_error("bad_request", format!("this endpoint speaks version {}", self.version)));
                }
                if self.hello {
                    return Err(api_error("bad_request", "hello was already sent"));
                }
                self.recv_credit = match request.get("recvCredit") {
                    None | Some(Value::Null) => false,
                    Some(Value::Bool(on)) => *on,
                    Some(_) => return Err(api_error("bad_request", "recvCredit must be a boolean")),
                };
                self.gauges.recv_credit.store(self.recv_credit, Ordering::Relaxed);
                if self.version == 1 {
                    self.regular = Some(Regular { node: node.clone(), policy: TorPolicy::Auto });
                    self.hello = true;
                    let hint = self.app.hint.borrow().clone();
                    let ok = json!({ "peerId": node.peer_id().to_string(), "hint": hint, "limits": self.limits() });
                    self.reply(id, ok).await;
                    return Ok(());
                }
                let (regular, onion_only) = Self::identities_asked(request)?;
                if self.version >= 3 {
                    return self.hello_v3(id, request, regular, onion_only).await;
                }
                let ok = self.open_identities(regular, onion_only).await?;
                self.reply(id, ok).await;
            }
            "auth" => {
                let Some(fs) = self.waiting.as_ref().and_then(|w| w.fs.as_ref()) else {
                    return Err(api_error("bad_request", "no fs challenge is waiting for an answer"));
                };
                let proof = request.get("fs").and_then(|f| f.get("proof")).and_then(Value::as_str).unwrap_or_default();
                if !fs.verify(proof) {
                    return Err(api_error("unauthorized", "wrong fs proof"));
                }
                let waiting = self.waiting.take().expect("checked above");
                let authorized = crate::auth::Authorized { grant: None, scopes: crate::auth::Scopes::all(), origin: None };
                let ok = self.authorize(authorized, waiting.regular, waiting.onion_only).await?;
                self.reply(id, ok).await;
            }
            "register" => {
                let protocol = str_field("protocol")?.to_owned();
                self.may_use(&protocol)?;
                let purpose = request.get("purpose").and_then(Value::as_str).map(str::to_owned);
                if self.protocols.contains_key(&protocol) {
                    return Err(api_error("protocol_taken", format!("{protocol} is already registered")));
                }
                let mut tasks = Vec::new();
                for (ident, node, policy) in self.nodes() {
                    let accepted = accept(&node, ident, &protocol, purpose.clone(), framing, policy, ctl.clone());
                    match accepted {
                        Ok(task) => tasks.push(task),
                        Err(e) => {
                            tasks.iter().for_each(AbortHandle::abort);
                            return Err(e);
                        }
                    }
                }
                self.protocols.insert(protocol, tasks);
                self.reply(id, json!({})).await;
            }
            "unregister" => {
                let protocol = str_field("protocol")?;
                let tasks = self.protocols.remove(protocol).ok_or_else(|| api_error("not_registered", protocol))?;
                tasks.iter().for_each(AbortHandle::abort); // drops the accepting handles
                self.reply(id, json!({})).await;
            }
            "get_node_hint" if self.version == 1 => {
                let hint = self.app.hint.borrow().clone();
                self.reply(id, json!({ "hint": hint })).await;
            }
            "get_node_hint" => {
                let ok = self.identities().await?;
                self.reply(id, ok).await;
            }
            "open" => {
                let (peer, protocol) = (peer_field()?, str_field("protocol")?.to_owned());
                self.may_use(&protocol)?;
                let purpose = request.get("purpose").and_then(Value::as_str).map(str::to_owned);
                match request.get("kind").and_then(Value::as_str) {
                    None | Some("stream") => {}
                    Some(other) => return Err(api_error("unsupported_kind", format!("{other} channels don't exist yet"))),
                }
                let (ident, node, policy) = self.route(request, hint.as_deref())?;
                tokio::spawn(async move {
                    let opened = open(&node, peer, hint.as_deref(), &protocol, framing, policy).await;
                    let _ = ctl.send(Ctl::Opened { id, protocol, purpose, ident, opened });
                });
            }
            "publish" => {
                let relays = match request.get("relays") {
                    None | Some(Value::Null) => 1,
                    Some(n) => n.as_u64().filter(|n| (1..=4).contains(n)).ok_or_else(|| api_error("bad_request", "relays must be 1 to 4"))? as usize,
                };
                let candidates = match request.get("via") {
                    None | Some(Value::Null) => Vec::new(),
                    Some(Value::Array(addrs)) => addrs
                        .iter()
                        .map(|a| a.as_str().and_then(|a| a.parse().ok()))
                        .collect::<Option<Vec<libp2p_rtc::Multiaddr>>>()
                        .ok_or_else(|| api_error("bad_request", "via must list multiaddrs ending in /p2p/<relay>"))?,
                    Some(_) => return Err(api_error("bad_request", "via must be an array")),
                };
                let mirrors = match request.get("mirrors") {
                    None | Some(Value::Null) => 0,
                    Some(n) => n
                        .as_u64()
                        .filter(|n| *n <= libp2p_rtc::replicate::MAX_MIRRORS as u64)
                        .ok_or_else(|| api_error("bad_request", format!("mirrors must be 0 to {}", libp2p_rtc::replicate::MAX_MIRRORS)))?
                        as usize,
                };
                let node = self.node_as(request)?;
                let ident = Self::parse_as(request)?.unwrap_or(As::Regular);
                tokio::spawn(async move {
                    let opened = node.publish(PublishOptions { relays, candidates, mirrors, ..PublishOptions::default() }).await.map(Opened::Publication).map_err(Into::into);
                    let _ = ctl.send(Ctl::Opened { id, protocol: libp2p_rtc::replicate::PROTOCOL.into(), purpose: None, ident, opened });
                });
            }
            "subscribe" => {
                let ticket = Ticket::decode(str_field("ticket")?)?;
                let node = self.node_as(request)?;
                let ident = Self::parse_as(request)?.unwrap_or(As::Regular);
                tokio::spawn(async move {
                    let opened = node.subscribe(&ticket).await.map(|s| Opened::Subscription(s, ticket.publisher)).map_err(Into::into);
                    let _ = ctl.send(Ctl::Opened { id, protocol: libp2p_rtc::replicate::PROTOCOL.into(), purpose: None, ident, opened });
                });
            }
            "set_header" => {
                let ch = request.get("ch").and_then(Value::as_u64).ok_or_else(|| api_error("bad_request", "missing ch"))? as u32;
                let header = data_encoding::BASE64.decode(str_field("header")?.as_bytes()).map_err(|_| api_error("bad_request", "header must be base64"))?;
                let entry = self.channels.get(&ch).filter(|e| e.publication).ok_or_else(|| api_error("unknown_channel", format!("{ch} isn't a publication")))?;
                // After the frames sent before it, like close.
                entry.tx.try_send(WriteCmd::Header(header)).map_err(|_| api_error("no_credit", "channel queue is full"))?;
                self.reply(id, json!({})).await;
            }
            "credit" => {
                let ch = request.get("ch").and_then(Value::as_u64).ok_or_else(|| api_error("bad_request", "missing ch"))? as u32;
                let n = request.get("messages").and_then(Value::as_u64).ok_or_else(|| api_error("bad_request", "missing messages"))?;
                let entry = self.channels.get(&ch).ok_or_else(|| api_error("unknown_channel", ch))?;
                let recv = entry.recv.as_ref().ok_or_else(|| api_error("bad_request", format!("channel {ch} has no receive credit")))?;
                // Credit only comes back, so it never passes the window it started with.
                if n == 0 || n > (WINDOW - recv.available_permits().min(WINDOW)) as u64 {
                    return Err(api_error("bad_request", format!("credit beyond the window of {WINDOW}")));
                }
                recv.add_permits(n as usize);
                self.reply(id, json!({})).await;
            }
            "close" | "reset" => {
                let ch = request.get("ch").and_then(Value::as_u64).ok_or_else(|| api_error("bad_request", "missing ch"))? as u32;
                let entry = self.channels.get(&ch).ok_or_else(|| api_error("unknown_channel", ch))?;
                let cmd = if op == "close" { WriteCmd::Close } else { WriteCmd::Reset };
                // The queue holds the window plus two commands, so this only fails for a client
                // that ignores credit.
                entry.tx.try_send(cmd).map_err(|_| api_error("no_credit", "channel queue is full"))?;
                if op == "reset" && entry.raw.is_some() {
                    entry.reader.abort();
                    self.finish(ch, Some(api_error("reset", "reset by this session"))).await;
                }
                self.reply(id, json!({})).await;
            }
            "topic_subscribe" => {
                let topic = str_field("topic")?.to_owned();
                self.may_use_topic(&topic)?;
                if !self.topics.contains_key(&topic) {
                    let mut tasks = Vec::new();
                    for (ident, node, _) in self.nodes() {
                        let mut subscription = node.topic_subscribe(&topic).await?;
                        let (out, version) = (self.out.clone(), self.version);
                        let task = tokio::spawn(async move {
                            while let Some(m) = subscription.next().await {
                                let mut ev = json!({ "ev": "topic", "topic": m.topic, "from": m.source.map(|p| p.to_string()), "data": data_encoding::BASE64.encode(&m.data) });
                                if version >= 2 {
                                    ev["as"] = ident.name().into();
                                }
                                if out.send(event(ev)).await.is_err() {
                                    return;
                                }
                            }
                        });
                        tasks.push(task.abort_handle());
                    }
                    self.topics.insert(topic, AbortOnDrop(tasks));
                }
                self.reply(id, json!({})).await;
            }
            "topic_unsubscribe" => {
                let topic = str_field("topic")?;
                self.topics.remove(topic).ok_or_else(|| api_error("not_subscribed", topic))?;
                self.reply(id, json!({})).await;
            }
            "topic_publish" => {
                let topic = str_field("topic")?.to_owned();
                self.may_use_topic(&topic)?;
                let data = data_encoding::BASE64.decode(str_field("data")?.as_bytes()).map_err(|_| api_error("bad_request", "data must be base64"))?;
                let node = self.node_as(request)?;
                tokio::spawn(async move {
                    let result = node.topic_publish(&topic, data).await.map(|()| json!({})).map_err(Into::into);
                    let _ = ctl.send(Ctl::Reply { id, result });
                });
            }
            "sign" => {
                let domain = str_field("domain")?;
                if let Some(a) = self.authorized.as_ref().filter(|_| self.version >= 3)
                    && !a.scopes.allow_sign(domain)
                {
                    return Err(api_error("forbidden", format!("this app may not sign for {domain}")));
                }
                let data = data_encoding::BASE64.decode(str_field("data")?.as_bytes()).map_err(|_| api_error("bad_request", "data must be base64"))?;
                let node = self.node_as(request)?;
                let signature = node.sign(domain, &data)?;
                let ok = json!({ "signature": data_encoding::BASE64.encode(&signature), "peerId": node.peer_id().to_string() });
                self.reply(id, ok).await;
            }
            "verify" => {
                let peer = peer_field()?;
                let decode = |name: &str| data_encoding::BASE64.decode(str_field(name)?.as_bytes()).map_err(|_| api_error("bad_request", format!("{name} must be base64")));
                let (data, signature) = (decode("data")?, decode("signature")?);
                let valid = libp2p_rtc::sign::verify(&peer, str_field("domain")?, &data, &signature);
                self.reply(id, json!({ "valid": valid })).await;
            }
            "graph" => {
                self.may_see_status_or_err()?;
                let node = self.node_as(request)?;
                tokio::spawn(async move {
                    let result = node.graph().await.map(|svg| json!({ "svg": svg })).map_err(Into::into);
                    let _ = ctl.send(Ctl::Reply { id, result });
                });
            }
            "status" => {
                self.may_see_status_or_err()?;
                let node = self.node_as(request)?;
                tokio::spawn(async move {
                    let result = match node.status().await {
                        Ok(status) => Ok(serde_json::to_value(status).expect("status serializes")),
                        Err(e) => Err(e.into()),
                    };
                    let _ = ctl.send(Ctl::Reply { id, result });
                });
            }
            other => return Err(api_error("bad_request", format!("unknown op {other:?}"))),
        }
        Ok(())
    }

    /// `regular` and `onionOnly` from a v2/v3 `hello`.
    fn identities_asked(request: &Value) -> Result<(Option<bool>, bool), ApiError> {
        let regular = match request.get("regular") {
            None | Some(Value::Null) | Some(Value::Bool(true)) => Some(true),
            Some(Value::Bool(false)) => None,
            Some(Value::Object(o)) => match o.get("tor") {
                None | Some(Value::Null) => Some(true),
                Some(Value::Bool(tor)) => Some(*tor),
                Some(_) => return Err(api_error("bad_request", "regular.tor must be a boolean")),
            },
            Some(_) => return Err(api_error("bad_request", "regular must be false or {tor}")),
        };
        let onion_only = match request.get("onionOnly") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(b)) => *b,
            Some(_) => return Err(api_error("bad_request", "onionOnly must be a boolean")),
        };
        if regular.is_none() && !onion_only {
            return Err(api_error("bad_request", "a session needs the regular identity, onionOnly, or both"));
        }
        Ok((regular, onion_only))
    }

    /// The `hello` reply's `limits`; `recvCredit` confirms that the session asked for it.
    fn limits(&self) -> Value {
        let mut limits = json!({ "maxMessage": MAX_MESSAGE, "window": WINDOW, "windowBytes": WINDOW_BYTES });
        if self.recv_credit {
            limits["recvCredit"] = true.into();
        }
        limits
    }

    /// Sets up the identities a v2/v3 session asked for; the `hello` reply.
    async fn open_identities(&mut self, regular: Option<bool>, onion_only: bool) -> Result<Value, ApiError> {
        let node = self.app.node.clone();
        self.regular = regular.map(|tor| Regular { node, policy: if tor { TorPolicy::Auto } else { TorPolicy::Never } });
        if onion_only {
            let onion = Onion::start(&self.app).await?;
            *self.gauges.onion.lock().expect("gauges lock poisoned") = Some(onion.node.clone());
            self.onion = Some(onion);
        }
        self.hello = true;
        let mut ok = self.identities().await?;
        ok["limits"] = self.limits();
        Ok(ok)
    }

    /// v3: the session may now do what `authorized` allows; the authorized `hello` reply.
    async fn authorize(&mut self, authorized: crate::auth::Authorized, regular: Option<bool>, onion_only: bool) -> Result<Value, ApiError> {
        let grant = json!({ "scopes": authorized.scopes, "origin": authorized.origin });
        self.authorized = Some(authorized);
        let mut ok = self.open_identities(regular, onion_only).await?;
        ok["grant"] = grant;
        Ok(ok)
    }

    /// v3 `hello`: authorized by a token or code, or answered with a challenge.
    async fn hello_v3(&mut self, id: Value, request: &Value, regular: Option<bool>, onion_only: bool) -> Result<(), ApiError> {
        // Sandboxed frames and some redirects send `Origin: null`: every such page shares it, so a
        // grant for it would let them all in.
        if self.client.origin.as_deref() == Some("null") {
            return Err(api_error("forbidden", "pages with an opaque origin (Origin: null, e.g. sandboxed frames) can't be told apart, so they can't be authorized"));
        }
        let text = |name: &str| request.get(name).and_then(Value::as_str).map(str::to_owned);
        let auth = request.get("auth").cloned().unwrap_or(Value::Null);
        let auth_text = |name: &str| auth.get(name).and_then(Value::as_str).map(str::to_owned);
        let app_name: String = text("app").unwrap_or_else(|| "An app".into()).chars().take(60).collect();
        let scopes = match request.get("scopes") {
            None | Some(Value::Null) => crate::auth::Scopes { protocols: vec![], status: false, topics: vec![], sign: vec![] },
            Some(v) => serde_json::from_value::<crate::auth::Scopes>(v.clone()).map_err(|e| api_error("bad_request", format!("scopes: {e}")))?,
        };
        if scopes.protocols.iter().chain(&scopes.topics).chain(&scopes.sign).any(|p| !p.starts_with('/')) {
            return Err(api_error("bad_request", "protocol, topic and signature prefixes start with /"));
        }
        let origin = self.client.origin.clone();
        let return_to = match (text("returnTo"), text("state")) {
            (None, _) => None,
            (Some(_), None) => return Err(api_error("bad_request", "returnTo needs state")),
            (Some(to), Some(state)) => {
                if origin.is_none() || crate::auth::origin_of(&to) != origin.as_deref() {
                    return Err(api_error("bad_request", "returnTo must be on the page's own origin"));
                }
                Some((to, state))
            }
        };

        let mut rejected = None;
        let credential = if let Some(code) = auth_text("code") {
            self.app.auth.exchange_code(&code, origin.as_deref()).map(|(a, token)| (a, Some(token))).map_err(|e| rejected = Some(e)).ok()
        } else if let Some(token) = auth_text("token").or_else(|| self.client.query_token.clone()) {
            self.app.auth.check_token(&token, origin.as_deref()).map(|a| (a, None)).map_err(|e| rejected = Some(e)).ok()
        } else {
            None
        };
        if let Some((authorized, new_token)) = credential {
            let mut ok = self.authorize(authorized, regular, onion_only).await?;
            if let Some(token) = new_token {
                ok["token"] = token.into();
            }
            self.reply(id, ok).await;
            return Ok(());
        }

        // A challenge: the session waits, able only to answer it.
        self.hello = true;
        let (decision_tx, mut decisions) = mpsc::unbounded_channel();
        let ctl = self.ctl.clone();
        tokio::spawn(async move {
            while let Some(decision) = decisions.recv().await {
                let _ = ctl.send(Ctl::Decision(decision));
            }
        });
        let request_id = self.app.auth.request(app_name, origin.clone(), scopes, return_to, decision_tx);
        let mut challenge = json!({ "ui": format!("http://{}/approve/{request_id}", self.client.host) });
        let mut fs = None;
        if let (None, Some(nonce)) = (&origin, auth_text("fsNonce")) {
            let started = self.app.auth.fs_challenge(&nonce).ok_or_else(|| api_error("bad_request", "fsNonce must be 32 bytes, hex"))?;
            challenge["fs"] = json!({ "path": self.app.auth.cookie_path, "nonce": started.node_nonce, "proof": started.node_proof });
            fs = Some(started);
        }
        self.waiting = Some(Waiting { regular, onion_only, fs });
        let mut ok = json!({ "challenge": challenge });
        if let Some(why) = rejected {
            ok["rejected"] = why.into();
        }
        self.reply(id, ok).await;
        Ok(())
    }

    /// v3: the user answered the `ui` challenge.
    async fn decided(&mut self, decision: crate::auth::Decision) {
        let Some(waiting) = self.waiting.take() else { return };
        match decision {
            crate::auth::Decision::Granted { token, authorized } => match self.authorize(authorized, waiting.regular, waiting.onion_only).await {
                Ok(hello) => self.send_json(json!({ "ev": "auth", "granted": true, "token": token, "hello": hello })).await,
                Err(e) => {
                    self.send_json(json!({ "ev": "auth", "granted": false, "error": e })).await;
                    self.closing = Some((1011, "setting up the session failed".into()));
                }
            },
            crate::auth::Decision::Denied => {
                self.send_json(json!({ "ev": "auth", "granted": false })).await;
                self.closing = Some((1008, "denied".into()));
            }
        }
    }

    /// v3: whether the grant covers `protocol`.
    fn may_use(&self, protocol: &str) -> Result<(), ApiError> {
        match &self.authorized {
            Some(a) if self.version >= 3 && !a.scopes.allow_protocol(protocol) => {
                Err(api_error("forbidden", format!("this app may not use {protocol}")))
            }
            _ => Ok(()),
        }
    }

    /// v3: whether the grant covers app topic `topic`.
    fn may_use_topic(&self, topic: &str) -> Result<(), ApiError> {
        match &self.authorized {
            Some(a) if self.version >= 3 && !a.scopes.allow_topic(topic) => Err(api_error("forbidden", format!("this app may not use topic {topic}"))),
            _ => Ok(()),
        }
    }

    /// `status`, `graph` and `node` events: always before v3, with the status scope from it.
    fn may_see_status(&self) -> bool {
        self.version < 3 || self.authorized.as_ref().is_some_and(|a| a.scopes.status)
    }

    fn may_see_status_or_err(&self) -> Result<(), ApiError> {
        if self.may_see_status() { Ok(()) } else { Err(api_error("forbidden", "this app may not see the node's status")) }
    }

    /// The identities this session has, with what they accept channels under.
    fn nodes(&self) -> Vec<(As, Node, TorPolicy)> {
        let regular = self.regular.iter().map(|r| (As::Regular, r.node.clone(), r.policy));
        regular.chain(self.onion.iter().map(|o| (As::Onion, o.node.clone(), TorPolicy::Auto))).collect()
    }

    fn node_of(&self, ident: As) -> Result<Node, ApiError> {
        let node = match ident {
            As::Regular => self.regular.as_ref().map(|r| r.node.clone()),
            As::Onion => self.onion.as_ref().map(|o| o.node.clone()),
        };
        node.ok_or_else(|| api_error("tor_policy", format!("this session has no {} identity", ident.name())))
    }

    fn parse_as(request: &Value) -> Result<Option<As>, ApiError> {
        match request.get("as").and_then(Value::as_str) {
            None => Ok(None),
            Some("regular") => Ok(Some(As::Regular)),
            Some("onion") => Ok(Some(As::Onion)),
            Some(other) => Err(api_error("bad_request", format!("unknown identity {other:?}"))),
        }
    }

    /// `status` and `graph`: of the identity `as` names, the regular one by default.
    fn node_as(&self, request: &Value) -> Result<Node, ApiError> {
        let ident = Self::parse_as(request)?.unwrap_or(if self.regular.is_some() { As::Regular } else { As::Onion });
        self.node_of(ident)
    }

    /// Which identity opens a channel, and under what tor policy: `as` if given, else the onion
    /// identity for a hint with only onion addresses, else the regular one.
    fn route(&self, request: &Value, hint: Option<&str>) -> Result<(As, Node, TorPolicy), ApiError> {
        let onion_hint = hint
            .and_then(|h| libp2p_rtc::decode_hint(h).ok())
            .is_some_and(|(_, addrs)| !addrs.is_empty() && addrs.iter().all(|a| a.iter().any(|p| matches!(p, libp2p::multiaddr::Protocol::Onion3(_)))));
        let ident = match Self::parse_as(request)? {
            Some(ident) => ident,
            None if onion_hint && self.onion.is_some() => As::Onion,
            None if self.regular.is_some() => As::Regular,
            None => As::Onion,
        };
        let node = self.node_of(ident)?;
        let asked = match request.get("tor").and_then(Value::as_str) {
            None => None,
            Some(_) if self.version == 1 => return Err(api_error("bad_request", "tor is a version 2 parameter")),
            Some("auto") => Some(TorPolicy::Auto),
            Some("never") => Some(TorPolicy::Never),
            Some("only") => Some(TorPolicy::Only),
            Some(other) => return Err(api_error("bad_request", format!("unknown tor policy {other:?}"))),
        };
        let policy = match (ident, self.regular.as_ref().map(|r| r.policy), asked) {
            (As::Onion, _, None | Some(TorPolicy::Auto | TorPolicy::Only)) => TorPolicy::Auto, // Tor is all it has
            (As::Onion, _, Some(TorPolicy::Never)) => return Err(api_error("tor_policy", "the onion identity only has Tor")),
            (As::Regular, Some(TorPolicy::Never), Some(TorPolicy::Only)) => {
                return Err(api_error("tor_policy", "this session's regular identity doesn't use Tor"));
            }
            (As::Regular, Some(base), None | Some(TorPolicy::Auto)) => base,
            (As::Regular, _, Some(asked)) => asked,
            (As::Regular, None, _) => unreachable!("node_of checked the regular identity"),
        };
        Ok((ident, node, policy))
    }

    /// v2: each identity's peer id and hint.
    async fn identities(&self) -> Result<Value, ApiError> {
        let mut ok = json!({ "regular": null, "onion": null });
        if let Some(regular) = &self.regular {
            ok["regular"] = json!({ "peerId": regular.node.peer_id().to_string(), "hint": regular.node.hint_with(regular.policy).await? });
        }
        if let Some(onion) = &self.onion {
            ok["onion"] = json!({ "peerId": onion.node.peer_id().to_string(), "hint": onion.node.hint().await? });
        }
        Ok(ok)
    }

    /// Our addresses changed: v1 gets the node's hint, v2 its regular identity's.
    async fn hint_changed(&mut self) {
        if !self.hello {
            return;
        }
        let event = match (&self.regular, self.version) {
            (Some(_), 1) => json!({ "ev": "hint", "hint": self.app.hint.borrow().clone() }),
            (Some(regular), _) => match regular.node.hint_with(regular.policy).await {
                Ok(hint) => json!({ "ev": "hint", "as": "regular", "hint": hint }),
                Err(_) => return,
            },
            // ponytail: an onion identity's address doesn't change while the session lasts.
            (None, _) => return,
        };
        self.send_json(event).await;
    }

    async fn reply(&self, id: Value, ok: Value) {
        self.send_json(json!({ "id": id, "ok": ok })).await;
    }

    /// Data: `u32 BE channel id | payload`.
    fn on_binary(&mut self, bytes: Bytes) -> Result<(), String> {
        if bytes.len() < 4 {
            return Err("binary frame shorter than a channel id".into());
        }
        let ch = u32::from_be_bytes(bytes[..4].try_into().expect("4 bytes"));
        let Some(entry) = self.channels.get_mut(&ch) else {
            tracing::debug!(ch, "data for a channel that's gone");
            return Ok(());
        };
        if entry.credit == 0 {
            return Err(format!("sent on channel {ch} without credit"));
        }
        entry.credit -= 1;
        entry.tx.try_send(WriteCmd::Data(bytes.slice(4..))).map_err(|_| format!("channel {ch} queue overflow"))
    }

    async fn on_ctl(&mut self, ctl: Ctl) {
        match ctl {
            Ctl::Reply { id, result } => match result {
                Ok(ok) => self.reply(id, ok).await,
                Err(err) => self.send_json(json!({ "id": id, "err": err })).await,
            },
            Ctl::Opened { id, protocol, purpose, ident, opened } => match opened {
                Ok(opened) => self.add(opened, &protocol, purpose, ident, Some(id)).await,
                Err(err) => self.send_json(json!({ "id": id, "err": err })).await,
            },
            Ctl::Incoming { protocol, purpose, ident, opened } => self.add(opened, &protocol, purpose, ident, None).await,
            Ctl::Credit { ch, n } => {
                if let Some(entry) = self.channels.get_mut(&ch) {
                    entry.credit += n;
                    self.send_json(json!({ "ev": "credit", "ch": ch, "messages": n })).await;
                }
            }
            Ctl::Gone { ch, error } => self.finish(ch, error).await,
            Ctl::Decision(decision) => self.decided(decision).await,
            Ctl::RawRead { ch, error } => self.raw_done(ch, true, error).await,
            Ctl::RawWritten { ch, error } => self.raw_done(ch, false, error).await,
        }
    }

    /// A raw stream ends once both directions are done, or at the first error.
    async fn raw_done(&mut self, ch: u32, read: bool, error: Option<ApiError>) {
        let Some(entry) = self.channels.get_mut(&ch) else { return };
        let done = entry.raw.get_or_insert((false, false));
        if read {
            done.0 = true;
        } else {
            done.1 = true;
        }
        if error.is_some() || *done == (true, true) {
            if let Some(entry) = self.channels.get(&ch) {
                entry.reader.abort();
                let _ = entry.tx.try_send(WriteCmd::Reset);
            }
            self.finish(ch, error).await;
        }
    }

    async fn finish(&mut self, ch: u32, error: Option<ApiError>) {
        if let Some(entry) = self.channels.remove(&ch) {
            entry.reader.abort();
            self.send_json(json!({ "ev": "closed", "ch": ch, "error": error })).await;
        }
    }

    /// Takes over a channel: assigns its id, announces it (the `open` reply, or an `incoming`
    /// event), starts its tasks and grants the first credit.
    async fn add(&mut self, opened: Opened, protocol: &str, purpose: Option<String>, ident: As, reply_to: Option<Value>) {
        let ch = self.next_ch;
        self.next_ch = self.next_ch.wrapping_add(1).max(1);
        let (peer, framing) = match &opened {
            Opened::Messages(channel, live) => (channel.peer(), if *live { "live" } else { "messages" }),
            Opened::Raw(stream) => (stream.peer(), "raw"),
            Opened::Publication(_) => (self.app.node.peer_id(), "messages"),
            Opened::Subscription(_, publisher) => (*publisher, "messages"),
        };
        match reply_to {
            Some(id) => {
                let mut ok = json!({ "ch": ch });
                if let Opened::Publication(publication) = &opened {
                    ok["ticket"] = publication.ticket().encode().into();
                }
                self.reply(id, ok).await
            }
            None => {
                let mut event = json!({ "ev": "incoming", "ch": ch, "peer": peer.to_string(), "protocol": protocol, "framing": framing });
                if self.version >= 2 {
                    event["as"] = ident.name().into();
                }
                self.send_json(event).await;
            }
        }
        let subscription = matches!(opened, Opened::Subscription(..));
        let publication = matches!(opened, Opened::Publication(..));
        // The window plus room for close and reset.
        let (tx, rx) = mpsc::channel(WINDOW + 2);
        let (out, ctl) = (self.out.clone(), self.ctl.clone());
        // Subscriptions drop frames for whoever is behind, so nobody waits for their client.
        let recv = (self.recv_credit && !subscription && !publication).then(|| Arc::new(Semaphore::new(WINDOW)));
        let recv_credit = recv.clone();
        let (reader, raw) = match opened {
            Opened::Messages(channel, live) => {
                let state = channel.state();
                let (reader, writer) = channel.split();
                tokio::spawn(write_messages(ch, writer, live, rx, ctl.clone()));
                (tokio::spawn(read_messages(ch, reader, state, recv_credit, out, ctl)).abort_handle(), None)
            }
            Opened::Raw(stream) => {
                let (read, write) = stream.split();
                tokio::spawn(write_raw(ch, write, rx, ctl.clone()));
                (tokio::spawn(read_raw(ch, read, recv_credit, out, ctl)).abort_handle(), Some((false, false)))
            }
            Opened::Publication(publication) => {
                let (tickets, subscribers) = (publication.tickets(), publication.subscribers());
                tokio::spawn(write_publication(ch, publication, rx, ctl));
                (tokio::spawn(announce_publication(ch, tickets, subscribers, out)).abort_handle(), None)
            }
            Opened::Subscription(subscription, _) => {
                tokio::spawn(write_nothing(ch, rx, ctl.clone()));
                (tokio::spawn(read_subscription(ch, subscription, out, ctl)).abort_handle(), None)
            }
        };
        let tagger = self.node_of(ident).unwrap_or_else(|_| self.app.node.clone());
        let _purpose = purpose.map(|p| tagger.tag(peer, p));
        // A subscription is receive-only: no credit, so sending on it is a protocol error.
        let credit = if subscription { 0 } else { WINDOW };
        self.channels.insert(ch, ChanEntry { tx, credit, recv, reader, raw, publication, _open: OpenChannel::new(), _purpose });
        if credit > 0 {
            self.send_json(json!({ "ev": "credit", "ch": ch, "messages": credit })).await;
        }
    }

    fn teardown(&mut self) {
        for task in self.protocols.drain().flat_map(|(_, tasks)| tasks) {
            task.abort();
        }
        // Writer tasks reset their channels once their queue closes; readers just stop.
        for (_, entry) in self.channels.drain() {
            let _ = entry.tx.try_send(WriteCmd::Reset);
            entry.reader.abort();
        }
    }
}

/// Connects first if needed: hint, known addresses, then discovery.
async fn open(node: &Node, peer: PeerId, hint: Option<&str>, protocol: &str, framing: Framing, policy: TorPolicy) -> Result<Opened, ApiError> {
    node.connect_with(peer, hint, policy).await?;
    Ok(if framing == Framing::Raw {
        Opened::Raw(node.open_raw_with(peer, protocol, policy).await?)
    } else {
        Opened::Messages(node.open_channel_with(peer, protocol, policy).await?, framing == Framing::Live)
    })
}

/// Hands `node`'s inbound channels on `protocol` to the session, as `ident`'s.
fn accept(
    node: &Node,
    ident: As,
    protocol: &str,
    purpose: Option<String>,
    framing: Framing,
    policy: TorPolicy,
    ctl: mpsc::UnboundedSender<Ctl>,
) -> Result<AbortHandle, ApiError> {
    let protocol_name = protocol.to_owned();
    let live = framing == Framing::Live;
    let task = if framing == Framing::Raw {
        let mut incoming = node.accept_raw_with(protocol, policy)?;
        tokio::spawn(async move {
            while let Some(stream) = incoming.next().await {
                let (protocol, purpose) = (protocol_name.clone(), purpose.clone());
                let _ = ctl.send(Ctl::Incoming { protocol, purpose, ident, opened: Opened::Raw(stream) });
            }
        })
    } else {
        let mut incoming = node.accept_with(protocol, policy)?;
        tokio::spawn(async move {
            while let Some(channel) = incoming.next().await {
                let (protocol, purpose) = (protocol_name.clone(), purpose.clone());
                let _ = ctl.send(Ctl::Incoming { protocol, purpose, ident, opened: Opened::Messages(channel, live) });
            }
        })
    };
    Ok(task.abort_handle())
}

fn frame(ch: u32, payload: &[u8]) -> Message {
    let mut bytes = Vec::with_capacity(4 + payload.len());
    bytes.extend_from_slice(&ch.to_be_bytes());
    bytes.extend_from_slice(payload);
    Message::Binary(bytes.into())
}

/// Tasks that end with their owner (a session's topic subscription).
struct AbortOnDrop(Vec<AbortHandle>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.iter().for_each(AbortHandle::abort);
    }
}

fn event(value: Value) -> Message {
    Message::Text(value.to_string().into())
}

/// Credit goes back to the client once a message is in the channel's window: batched, at least
/// every half window and whenever the queue runs empty.
struct CreditBack {
    ch: u32,
    pending: usize,
    ctl: mpsc::UnboundedSender<Ctl>,
}

impl CreditBack {
    fn one(&mut self, queue_empty: bool) {
        self.pending += 1;
        if queue_empty || self.pending >= WINDOW / 2 {
            let _ = self.ctl.send(Ctl::Credit { ch: self.ch, n: std::mem::take(&mut self.pending) });
        }
    }
}

async fn write_messages(ch: u32, mut writer: libp2p_rtc::ChannelWriter, live: bool, mut rx: mpsc::Receiver<WriteCmd>, ctl: mpsc::UnboundedSender<Ctl>) {
    let mut credit = CreditBack { ch, pending: 0, ctl };
    while let Some(cmd) = rx.recv().await {
        match cmd {
            WriteCmd::Data(message) => {
                // Fails only once the channel is closed or gone; its `closed` event tells the client.
                // Live: never waits, so credit comes straight back.
                let _ = if live { writer.send_latest(&message) } else { writer.send(&message).await };
                credit.one(rx.is_empty());
            }
            WriteCmd::Close => {
                let _ = writer.close().await;
            }
            WriteCmd::Header(_) => {} // refused for anything but publications
            WriteCmd::Reset => break,
        }
    }
    // Reset, or the session ended: either way the channel is aborted.
    writer.reset();
}

/// Waits until the client has receive credit, if its session uses it. Only the channel's reader
/// takes credit, so what this saw is still there when the reader spends it.
async fn recv_credit(credit: &Option<Arc<Semaphore>>) {
    if let Some(credit) = credit {
        drop(credit.acquire().await);
    }
}

fn spend(credit: &Option<Arc<Semaphore>>) {
    if let Some(credit) = credit {
        credit.forget_permits(1);
    }
}

async fn read_messages(
    ch: u32,
    mut reader: libp2p_rtc::ChannelReader,
    mut state: tokio::sync::watch::Receiver<ChannelState>,
    credit: Option<Arc<Semaphore>>,
    out: mpsc::Sender<Message>,
    ctl: mpsc::UnboundedSender<Ctl>,
) {
    let mut eof = false;
    loop {
        tokio::select! {
            // Without credit nothing is read, so nothing is acknowledged and the peer's sends wait.
            message = async { recv_credit(&credit).await; reader.recv_frame().await }, if !eof => match message {
                Ok(Some(Frame::Data(message))) => {
                    spend(&credit);
                    if out.send(frame(ch, &message)).await.is_err() {
                        return;
                    }
                }
                Ok(Some(Frame::Gap(lost))) => {
                    if out.send(event(json!({ "ev": "gap", "ch": ch, "lost": lost }))).await.is_err() {
                        return;
                    }
                }
                Ok(Some(Frame::Header(_))) => {} // only subscriptions have one
                Ok(None) => {
                    eof = true;
                    let _ = out.send(event(json!({ "ev": "eof", "ch": ch }))).await;
                }
                Err(_) => eof = true, // the reason arrives with `closed`
            },
            changed = state.changed() => {
                if changed.is_err() {
                    break;
                }
                let current = state.borrow_and_update().clone();
                let ev = match current {
                    ChannelState::Stalled => "stalled",
                    ChannelState::Open => "resumed",
                    ChannelState::Closed(_) => break,
                };
                let _ = out.send(event(json!({ "ev": ev, "ch": ch }))).await;
            }
        }
    }
    // Deliver what arrived before the channel ended, without waiting for credit: `closed` must
    // come even if the client returns none.
    while !eof {
        match reader.recv_frame().await {
            Ok(Some(Frame::Data(message))) => {
                let _ = out.send(frame(ch, &message)).await;
            }
            Ok(Some(Frame::Gap(lost))) => {
                let _ = out.send(event(json!({ "ev": "gap", "ch": ch, "lost": lost }))).await;
            }
            Ok(Some(Frame::Header(_))) => {}
            Ok(None) => {
                eof = true;
                let _ = out.send(event(json!({ "ev": "eof", "ch": ch }))).await;
            }
            Err(_) => eof = true,
        }
    }
    let error = match state.borrow().clone() {
        ChannelState::Closed(Some(reason)) => Some(reason.into()),
        _ => None,
    };
    let _ = ctl.send(Ctl::Gone { ch, error });
}

/// Sends the client's frames into a publication; `close` (or the session ending) ends the stream.
async fn write_publication(ch: u32, mut publication: Publication, mut rx: mpsc::Receiver<WriteCmd>, ctl: mpsc::UnboundedSender<Ctl>) {
    let mut credit = CreditBack { ch, pending: 0, ctl: ctl.clone() };
    let error = loop {
        match rx.recv().await {
            Some(WriteCmd::Data(frame)) => {
                if let Err(e) = publication.send(&frame).await {
                    break Some(e.into());
                }
                credit.one(rx.is_empty());
            }
            Some(WriteCmd::Header(header)) => {
                if let Err(e) = publication.set_header(&header).await {
                    break Some(e.into());
                }
            }
            Some(WriteCmd::Close | WriteCmd::Reset) | None => break None,
        }
    };
    publication.close();
    let _ = ctl.send(Ctl::Gone { ch, error });
}

/// Tells the client when a publication moved to other relays (it shares the new ticket), and
/// who subscribes and leaves.
async fn announce_publication(
    ch: u32,
    mut tickets: tokio::sync::watch::Receiver<Ticket>,
    mut subscribers: tokio::sync::watch::Receiver<HashSet<PeerId>>,
    out: mpsc::Sender<Message>,
) {
    let mut known = HashSet::new();
    loop {
        let events = tokio::select! {
            changed = tickets.changed() => {
                if changed.is_err() {
                    return;
                }
                vec![json!({ "ev": "ticket", "ch": ch, "ticket": tickets.borrow_and_update().encode() })]
            }
            changed = subscribers.changed() => {
                if changed.is_err() {
                    return;
                }
                let now = subscribers.borrow_and_update().clone();
                let joined = now.difference(&known).map(|p| json!({ "ev": "subscribed", "ch": ch, "peer": p.to_string() }));
                let left = known.difference(&now).map(|p| json!({ "ev": "unsubscribed", "ch": ch, "peer": p.to_string() }));
                let events = joined.chain(left).collect();
                known = now;
                events
            }
        };
        for e in events {
            if out.send(event(e)).await.is_err() {
                return;
            }
        }
    }
}

/// A receive-only channel's writer: `close` or `reset` from the client ends it.
async fn write_nothing(ch: u32, mut rx: mpsc::Receiver<WriteCmd>, ctl: mpsc::UnboundedSender<Ctl>) {
    if rx.recv().await.is_some() {
        let _ = ctl.send(Ctl::Gone { ch, error: None });
    }
}

/// Frames to the client as binary messages, losses as `gap` events, the header as a `header`
/// event and the binary message after it.
async fn read_subscription(ch: u32, mut subscription: Subscription, out: mpsc::Sender<Message>, ctl: mpsc::UnboundedSender<Ctl>) {
    let error = loop {
        let message = match subscription.next().await {
            Some(Ok(Frame::Data(data))) => frame(ch, &data),
            Some(Ok(Frame::Gap(lost))) => event(json!({ "ev": "gap", "ch": ch, "lost": lost })),
            Some(Ok(Frame::Header(header))) => {
                if out.send(event(json!({ "ev": "header", "ch": ch }))).await.is_err() {
                    return;
                }
                frame(ch, &header)
            }
            Some(Err(e)) => break Some(e.into()),
            None => {
                let _ = out.send(event(json!({ "ev": "eof", "ch": ch }))).await;
                break None;
            }
        };
        if out.send(message).await.is_err() {
            return;
        }
    };
    let _ = ctl.send(Ctl::Gone { ch, error });
}

async fn write_raw(ch: u32, mut write: futures::io::WriteHalf<RawStream>, mut rx: mpsc::Receiver<WriteCmd>, ctl: mpsc::UnboundedSender<Ctl>) {
    let mut credit = CreditBack { ch, pending: 0, ctl: ctl.clone() };
    while let Some(cmd) = rx.recv().await {
        let closing = matches!(cmd, WriteCmd::Close);
        let result = match cmd {
            WriteCmd::Data(bytes) => {
                let written = write.write_all(&bytes).await;
                credit.one(rx.is_empty());
                written
            }
            WriteCmd::Close => write.close().await,
            WriteCmd::Header(_) => Ok(()), // refused for anything but publications
            WriteCmd::Reset => return, // dropping both halves resets the stream
        };
        match result {
            Err(e) => {
                let _ = ctl.send(Ctl::RawWritten { ch, error: Some(api_error("io", e)) });
                return;
            }
            Ok(()) if closing => {
                let _ = ctl.send(Ctl::RawWritten { ch, error: None });
            }
            Ok(()) => {}
        }
    }
}

async fn read_raw(ch: u32, mut read: futures::io::ReadHalf<RawStream>, credit: Option<Arc<Semaphore>>, out: mpsc::Sender<Message>, ctl: mpsc::UnboundedSender<Ctl>) {
    let mut buf = vec![0u8; RAW_CHUNK];
    let error = loop {
        // Without credit the stream isn't read, and libp2p's flow control stops the peer.
        recv_credit(&credit).await;
        match read.read(&mut buf).await {
            Ok(0) => {
                let _ = out.send(event(json!({ "ev": "eof", "ch": ch }))).await;
                break None;
            }
            Ok(n) => {
                spend(&credit);
                if out.send(frame(ch, &buf[..n])).await.is_err() {
                    return;
                }
            }
            Err(e) => break Some(api_error("io", e)),
        }
    };
    let _ = ctl.send(Ctl::RawRead { ch, error });
}
