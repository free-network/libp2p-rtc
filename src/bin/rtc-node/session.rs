//! One WebSocket client: requests, events, and its protocols and channels (PROTOCOL.md).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::body::Bytes;
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use futures::{AsyncReadExt, AsyncWriteExt, SinkExt, StreamExt};
use libp2p_rtc::{Channel, ChannelState, CloseReason, Error, PeerId, RawStream, MAX_MESSAGE, WINDOW};
use serde::Serialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio::task::AbortHandle;

use crate::App;

/// Frames queued towards the client; when it reads slowly, channels stop reading their streams.
const OUT_QUEUE: usize = 64;
const RAW_CHUNK: usize = 64 * 1024;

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
        };
        api_error(code, reason)
    }
}

enum Opened {
    Messages(Channel),
    Raw(RawStream),
}

/// What tasks report back to the session loop.
enum Ctl {
    Reply { id: Value, result: Result<Value, ApiError> },
    Opened { id: Value, protocol: String, purpose: Option<String>, opened: Result<Opened, ApiError> },
    Incoming { protocol: String, purpose: Option<String>, opened: Opened },
    Credit { ch: u32, n: usize },
    /// A message channel finished.
    Gone { ch: u32, error: Option<ApiError> },
    RawRead { ch: u32, error: Option<ApiError> },
    RawWritten { ch: u32, error: Option<ApiError> },
}

enum WriteCmd {
    Data(Bytes),
    Close,
    Reset,
}

struct ChanEntry {
    tx: mpsc::Sender<WriteCmd>,
    credit: usize,
    reader: AbortHandle,
    /// Raw streams: whether reading and writing are done.
    raw: Option<(bool, bool)>,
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

struct Session {
    app: Arc<App>,
    out: mpsc::Sender<Message>,
    ctl: mpsc::UnboundedSender<Ctl>,
    channels: HashMap<u32, ChanEntry>,
    protocols: HashMap<String, AbortHandle>,
    next_ch: u32,
    hello: bool,
}

pub async fn run(socket: WebSocket, app: Arc<App>) {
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
    let mut session =
        Session { app, out, ctl, channels: HashMap::new(), protocols: HashMap::new(), next_ch: 1, hello: false };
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
                Ok(json) => {
                    session.send_text(json.to_string()).await;
                    Ok(())
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(n, "session missed node events");
                    Ok(())
                }
                Err(_) => break Some((1001, "node stopping".into())),
            },
            _ = stop.changed() => break Some((1012, "node restarting".into())),
        };
        if events.is_none() && session.hello {
            events = Some(session.app.events.subscribe());
        }
        if let Err(why) = result {
            break Some((1008, why));
        }
    };

    session.teardown();
    if let Some((code, reason)) = close {
        let _ = session.out.send(Message::Close(Some(CloseFrame { code, reason: reason.into() }))).await;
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
        let raw = match request.get("framing").and_then(Value::as_str) {
            None | Some("messages") => false,
            Some("raw") => true,
            Some(other) => return Err(api_error("bad_request", format!("unknown framing {other}"))),
        };
        let node = self.app.node.clone();
        let ctl = self.ctl.clone();
        match op {
            "hello" => {
                if request.get("version").and_then(Value::as_u64) != Some(1) {
                    return Err(api_error("bad_request", "only version 1 is spoken"));
                }
                self.hello = true;
                let hint = self.app.hint.borrow().clone();
                self.reply(id, json!({
                    "peerId": node.peer_id().to_string(),
                    "hint": hint,
                    "limits": { "maxMessage": MAX_MESSAGE, "window": WINDOW },
                }))
                .await;
            }
            "register" => {
                let protocol = str_field("protocol")?.to_owned();
                let purpose = request.get("purpose").and_then(Value::as_str).map(str::to_owned);
                if self.protocols.contains_key(&protocol) {
                    return Err(api_error("protocol_taken", format!("{protocol} is already registered")));
                }
                let task = if raw {
                    let mut incoming = node.accept_raw(&protocol)?;
                    let protocol = protocol.clone();
                    tokio::spawn(async move {
                        while let Some(stream) = incoming.next().await {
                            let (protocol, purpose) = (protocol.clone(), purpose.clone());
                            let _ = ctl.send(Ctl::Incoming { protocol, purpose, opened: Opened::Raw(stream) });
                        }
                    })
                } else {
                    let mut incoming = node.accept(&protocol)?;
                    let protocol = protocol.clone();
                    tokio::spawn(async move {
                        while let Some(channel) = incoming.next().await {
                            let (protocol, purpose) = (protocol.clone(), purpose.clone());
                            let _ = ctl.send(Ctl::Incoming { protocol, purpose, opened: Opened::Messages(channel) });
                        }
                    })
                };
                self.protocols.insert(protocol, task.abort_handle());
                self.reply(id, json!({})).await;
            }
            "unregister" => {
                let protocol = str_field("protocol")?;
                let task = self.protocols.remove(protocol).ok_or_else(|| api_error("not_registered", protocol))?;
                task.abort(); // drops the accepting handle
                self.reply(id, json!({})).await;
            }
            "get_node_hint" => {
                let hint = self.app.hint.borrow().clone();
                self.reply(id, json!({ "hint": hint })).await;
            }
            "open" => {
                let (peer, protocol) = (peer_field()?, str_field("protocol")?.to_owned());
                let purpose = request.get("purpose").and_then(Value::as_str).map(str::to_owned);
                match request.get("kind").and_then(Value::as_str) {
                    None | Some("stream") => {}
                    Some(other) => return Err(api_error("unsupported_kind", format!("{other} channels don't exist yet"))),
                }
                tokio::spawn(async move {
                    let opened = open(&node, peer, hint.as_deref(), &protocol, raw).await;
                    let _ = ctl.send(Ctl::Opened { id, protocol, purpose, opened });
                });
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
            "graph" => {
                tokio::spawn(async move {
                    let result = node.graph().await.map(|svg| json!({ "svg": svg })).map_err(Into::into);
                    let _ = ctl.send(Ctl::Reply { id, result });
                });
            }
            "status" => {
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
            Ctl::Opened { id, protocol, purpose, opened } => match opened {
                Ok(opened) => self.add(opened, &protocol, purpose, Some(id)).await,
                Err(err) => self.send_json(json!({ "id": id, "err": err })).await,
            },
            Ctl::Incoming { protocol, purpose, opened } => self.add(opened, &protocol, purpose, None).await,
            Ctl::Credit { ch, n } => {
                if let Some(entry) = self.channels.get_mut(&ch) {
                    entry.credit += n;
                    self.send_json(json!({ "ev": "credit", "ch": ch, "messages": n })).await;
                }
            }
            Ctl::Gone { ch, error } => self.finish(ch, error).await,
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
        if self.channels.remove(&ch).is_some() {
            self.send_json(json!({ "ev": "closed", "ch": ch, "error": error })).await;
        }
    }

    /// Takes over a channel: assigns its id, announces it (the `open` reply, or an `incoming`
    /// event), starts its tasks and grants the first credit.
    async fn add(&mut self, opened: Opened, protocol: &str, purpose: Option<String>, reply_to: Option<Value>) {
        let ch = self.next_ch;
        self.next_ch = self.next_ch.wrapping_add(1).max(1);
        let (peer, framing) = match &opened {
            Opened::Messages(channel) => (channel.peer(), "messages"),
            Opened::Raw(stream) => (stream.peer(), "raw"),
        };
        match reply_to {
            Some(id) => self.reply(id, json!({ "ch": ch })).await,
            None => {
                let event = json!({ "ev": "incoming", "ch": ch, "peer": peer.to_string(), "protocol": protocol, "framing": framing });
                self.send_json(event).await;
            }
        }
        // The window plus room for close and reset.
        let (tx, rx) = mpsc::channel(WINDOW + 2);
        let (out, ctl) = (self.out.clone(), self.ctl.clone());
        let (reader, raw) = match opened {
            Opened::Messages(channel) => {
                let state = channel.state();
                let (reader, writer) = channel.split();
                tokio::spawn(write_messages(ch, writer, rx, ctl.clone()));
                (tokio::spawn(read_messages(ch, reader, state, out, ctl)).abort_handle(), None)
            }
            Opened::Raw(stream) => {
                let (read, write) = stream.split();
                tokio::spawn(write_raw(ch, write, rx, ctl.clone()));
                (tokio::spawn(read_raw(ch, read, out, ctl)).abort_handle(), Some((false, false)))
            }
        };
        let _purpose = purpose.map(|p| self.app.node.tag(peer, p));
        self.channels.insert(ch, ChanEntry { tx, credit: WINDOW, reader, raw, _open: OpenChannel::new(), _purpose });
        self.send_json(json!({ "ev": "credit", "ch": ch, "messages": WINDOW })).await;
    }

    fn teardown(&mut self) {
        for (_, task) in self.protocols.drain() {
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
async fn open(node: &libp2p_rtc::Node, peer: PeerId, hint: Option<&str>, protocol: &str, raw: bool) -> Result<Opened, ApiError> {
    node.connect(peer, hint).await?;
    Ok(if raw {
        Opened::Raw(node.open_raw(peer, protocol).await?)
    } else {
        Opened::Messages(node.open_channel(peer, protocol).await?)
    })
}

fn frame(ch: u32, payload: &[u8]) -> Message {
    let mut bytes = Vec::with_capacity(4 + payload.len());
    bytes.extend_from_slice(&ch.to_be_bytes());
    bytes.extend_from_slice(payload);
    Message::Binary(bytes.into())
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

async fn write_messages(ch: u32, mut writer: libp2p_rtc::ChannelWriter, mut rx: mpsc::Receiver<WriteCmd>, ctl: mpsc::UnboundedSender<Ctl>) {
    let mut credit = CreditBack { ch, pending: 0, ctl };
    while let Some(cmd) = rx.recv().await {
        match cmd {
            WriteCmd::Data(message) => {
                // Fails only once the channel is closed or gone; its `closed` event tells the client.
                let _ = writer.send(&message).await;
                credit.one(rx.is_empty());
            }
            WriteCmd::Close => {
                let _ = writer.close().await;
            }
            WriteCmd::Reset => break,
        }
    }
    // Reset, or the session ended: either way the channel is aborted.
    writer.reset();
}

async fn read_messages(
    ch: u32,
    mut reader: libp2p_rtc::ChannelReader,
    mut state: tokio::sync::watch::Receiver<ChannelState>,
    out: mpsc::Sender<Message>,
    ctl: mpsc::UnboundedSender<Ctl>,
) {
    let mut eof = false;
    loop {
        tokio::select! {
            message = reader.recv(), if !eof => match message {
                Ok(Some(message)) => {
                    if out.send(frame(ch, &message)).await.is_err() {
                        return;
                    }
                }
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
    // Deliver what arrived before the channel ended.
    while !eof {
        match reader.recv().await {
            Ok(Some(message)) => {
                let _ = out.send(frame(ch, &message)).await;
            }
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

async fn read_raw(ch: u32, mut read: futures::io::ReadHalf<RawStream>, out: mpsc::Sender<Message>, ctl: mpsc::UnboundedSender<Ctl>) {
    let mut buf = vec![0u8; RAW_CHUNK];
    let error = loop {
        match read.read(&mut buf).await {
            Ok(0) => {
                let _ = out.send(event(json!({ "ev": "eof", "ch": ch }))).await;
                break None;
            }
            Ok(n) => {
                if out.send(frame(ch, &buf[..n])).await.is_err() {
                    return;
                }
            }
            Err(e) => break Some(api_error("io", e)),
        }
    };
    let _ = ctl.send(Ctl::RawRead { ch, error });
}
