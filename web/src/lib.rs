//! The wasm side of `@libp2p-rtc/web`: a libp2p-rtc node in the page. `ts/index.ts` wraps it in
//! the same `RtcNode`/`RtcChannel` API apps use with rtc-node. Every async method returns a
//! Promise built from cloned handles, since wasm-bindgen can't hold `&self` across an await.

use std::collections::HashSet;
use std::rc::Rc;

use futures::lock::Mutex;
use js_sys::{Function, Promise, Uint8Array};
use libp2p_rtc::{
    AutoRelay, Channel, ChannelReader, ChannelState, ChannelWriter, Config, Frame, Keypair, Multiaddr, Node, PeerBook, PeerId, Publication,
    PublishOptions, RelayBook, Subscription, Ticket, TorPolicy,
};
use serde::{Deserialize, Serialize};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::future_to_promise;

#[wasm_bindgen(start)]
fn init() {
    console_error_panic_hook::set_once();
}

/// Solves a proof-of-work challenge (JSON, as the node hands it to its solver) and returns the
/// counter as a decimal string. Blocks for as long as that takes: call it in a Web Worker.
#[wasm_bindgen(js_name = solveChallenge)]
pub fn solve_challenge(challenge: &str) -> Result<String, JsValue> {
    let challenge: libp2p_rtc::metering::Challenge = serde_json::from_str(challenge).map_err(js_err)?;
    Ok(challenge.solve().to_string())
}

/// A new identity, as libp2p's protobuf encoding: keep it (e.g. in IndexedDB) to stay the same peer.
#[wasm_bindgen(js_name = generateKey)]
pub fn generate_key() -> Uint8Array {
    let key = Keypair::generate_ed25519().to_protobuf_encoding().expect("ed25519 keys encode");
    Uint8Array::from(key.as_slice())
}

/// What a page passes to `start`, and gets from `state` to pass back next time.
#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Options {
    /// Relays to start from (`/…/tls/ws/p2p/<id>`); the default is the public relay.
    bootstrap: Option<Vec<String>>,
    /// Peers to stay connected to besides relays.
    mesh_peers: Option<usize>,
    /// `state()` from an earlier run: known peers and relays.
    state: Option<Saved>,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Saved {
    peers: PeerBook,
    relays: RelayBook,
}

fn js_err(e: impl std::fmt::Display) -> JsValue {
    JsError::new(&e.to_string()).into()
}

#[wasm_bindgen]
pub struct WasmNode {
    node: Node,
}

#[wasm_bindgen]
impl WasmNode {
    /// Starts a node with `key` (from `generateKey`) and `options` (see `Options`). `onEvent` gets
    /// every node event (`{type: "connected", peer, …}`; see libp2p-rtc's `Event`). `powSolver`,
    /// if given, solves proof-of-work off the page's thread: it gets a challenge as JSON and
    /// resolves to the counter as a string (`solveChallenge` in a Web Worker).
    pub fn start(key: Uint8Array, options: JsValue, on_event: Function, pow_solver: Option<Function>) -> Promise {
        if let Some(solver) = pow_solver {
            libp2p_rtc::set_pow_solver(Rc::new(move |challenge| {
                let json = serde_json::to_string(&challenge).expect("challenges serialize");
                let promise = solver.call1(&JsValue::NULL, &json.into()).ok().and_then(|p| p.dyn_into::<Promise>().ok());
                Box::pin(async move {
                    let counter = wasm_bindgen_futures::JsFuture::from(promise?).await.ok()?;
                    counter.as_string()?.parse().ok()
                })
            }));
        }
        future_to_promise(async move {
            let keypair = Keypair::from_protobuf_encoding(&key.to_vec()).map_err(js_err)?;
            let options: Options =
                if options.is_undefined() || options.is_null() { Options::default() } else { serde_wasm_bindgen::from_value(options)? };
            let mut config = Config::new(keypair);
            let saved = options.state.unwrap_or_default();
            config.peers = saved.peers;
            if let Some(n) = options.mesh_peers {
                config.mesh_peers = n;
            }
            let mut auto_relay = AutoRelay { book: saved.relays, ..AutoRelay::default() };
            if let Some(bootstrap) = options.bootstrap {
                auto_relay.bootstrap = bootstrap.iter().map(|a| a.parse::<Multiaddr>()).collect::<Result<_, _>>().map_err(js_err)?;
            }
            config.auto_relay = Some(auto_relay);
            let (node, mut events) = Node::start(config).await.map_err(js_err)?;
            wasm_bindgen_futures::spawn_local(async move {
                while let Some(event) = events.recv().await {
                    if let Ok(event) = serde_wasm_bindgen::to_value(&event) {
                        let _ = on_event.call1(&JsValue::NULL, &event);
                    }
                }
            });
            Ok(WasmNode { node }.into())
        })
    }

    #[wasm_bindgen(getter, js_name = peerId)]
    pub fn peer_id(&self) -> String {
        self.node.peer_id().to_string()
    }

    /// Resolves to a hint other peers pass to `open` to reach us.
    pub fn hint(&self) -> Promise {
        let node = self.node.clone();
        future_to_promise(async move { Ok(node.hint().await.map_err(js_err)?.into()) })
    }

    /// Accepts message channels peers open on `protocol`; `onChannel` gets each `WasmChannel`.
    pub fn accept(&self, protocol: &str, on_channel: Function) -> Result<(), JsValue> {
        let mut incoming = self.node.accept(protocol).map_err(js_err)?;
        wasm_bindgen_futures::spawn_local(async move {
            while let Some(channel) = incoming.next().await {
                let _ = on_channel.call1(&JsValue::NULL, &WasmChannel::new(channel).into());
            }
        });
        Ok(())
    }

    /// Opens a channel to `peer` on `protocol`, connecting first (`hint` helps). `no_tor` keeps
    /// it off relays' onion pipes, whose far end is Tor.
    pub fn open(&self, peer: String, protocol: String, hint: Option<String>, no_tor: Option<bool>) -> Promise {
        let node = self.node.clone();
        let policy = if no_tor == Some(true) { TorPolicy::Never } else { TorPolicy::Auto };
        future_to_promise(async move {
            let peer: PeerId = peer.parse().map_err(js_err)?;
            node.connect_with(peer, hint.as_deref(), policy).await.map_err(js_err)?;
            let channel = node.open_channel_with(peer, &protocol, policy).await.map_err(js_err)?;
            Ok(WasmChannel::new(channel).into())
        })
    }

    /// Publishes a live stream through `relays` relays (1 if not given), picked by the node or
    /// from `via` (addresses ending in `/p2p/<relay>`), plus `mirrors` relays that copy it from
    /// those. Resolves to a `WasmPublication`.
    pub fn publish(&self, relays: Option<usize>, via: Option<Vec<String>>, mirrors: Option<usize>) -> Promise {
        let node = self.node.clone();
        future_to_promise(async move {
            let candidates = via.unwrap_or_default().iter().map(|a| a.parse::<Multiaddr>()).collect::<Result<_, _>>().map_err(js_err)?;
            let options = PublishOptions { relays: relays.unwrap_or(1), candidates, mirrors: mirrors.unwrap_or(0), ..PublishOptions::default() };
            let publication = node.publish(options).await.map_err(js_err)?;
            let (tickets, subscribers) = (publication.tickets(), publication.subscribers());
            Ok(WasmPublication {
                publication: Rc::new(Mutex::new(Some(publication))),
                tickets: Rc::new(Mutex::new(tickets)),
                subscribers: Rc::new(Mutex::new(subscribers)),
            }
            .into())
        })
    }

    /// Listens to the stream in `ticket` (`rts1.…`). Resolves to a `WasmSubscription`.
    pub fn subscribe(&self, ticket: String) -> Promise {
        let node = self.node.clone();
        future_to_promise(async move {
            let ticket = Ticket::decode(&ticket).map_err(js_err)?;
            let subscription = node.subscribe(&ticket).await.map_err(js_err)?;
            Ok(WasmSubscription { subscription: Rc::new(Mutex::new(Some(subscription))), stop: Rc::default() }.into())
        })
    }

    /// The node's `Status`: connections (with purposes), reservations, traffic, relays.
    pub fn status(&self) -> Promise {
        let node = self.node.clone();
        future_to_promise(async move {
            let status = node.status().await.map_err(js_err)?;
            Ok(serde_wasm_bindgen::to_value(&status)?)
        })
    }

    /// Flow control right now (`Node::flow`): `{ channels: [...], replicate: null }`.
    pub fn flow(&self) -> Result<JsValue, JsValue> {
        js_sys::JSON::parse(&serde_json::to_string(&self.node.flow()).map_err(js_err)?)
    }

    /// Buys relay credit from `relay` with proof-of-work (in the Web Worker the SDK sets up);
    /// resolves to the bytes granted. Nodes pay their debts by themselves; this pays ahead.
    #[wasm_bindgen(js_name = buyCredit)]
    pub fn buy_credit(&self, relay: String, bytes: f64) -> Promise {
        let node = self.node.clone();
        future_to_promise(async move {
            let relay: PeerId = relay.parse().map_err(js_err)?;
            Ok((node.buy_credit(relay, bytes as u64).await.map_err(js_err)? as f64).into())
        })
    }

    /// The connection graph as an SVG document.
    pub fn graph(&self) -> Promise {
        let node = self.node.clone();
        future_to_promise(async move { Ok(node.graph().await.map_err(js_err)?.into()) })
    }

    /// Every relay the node knows, with how it has treated us: `[{ id, addrs, standing, score,
    /// evidence, blocked, bootstrap }]` (standing: good, demoted, flagged or blocked).
    pub fn relays(&self) -> Result<JsValue, JsValue> {
        let relays: Vec<serde_json::Value> = self
            .node
            .relay_book()
            .relays
            .iter()
            .map(|(id, r)| {
                serde_json::json!({
                    "id": id.to_string(),
                    "addrs": r.addrs.iter().map(ToString::to_string).collect::<Vec<_>>(),
                    "standing": r.standing(),
                    "score": r.score.value(),
                    "evidence": r.score.evidence(),
                    "blocked": r.blocked,
                    "bootstrap": r.bootstrap,
                })
            })
            .collect();
        js_sys::JSON::parse(&serde_json::to_string(&relays).map_err(js_err)?)
    }

    /// Blocks `relay` (never used, and disconnected now), or unblocks it.
    #[wasm_bindgen(js_name = blockRelay)]
    pub fn block_relay(&self, relay: String, blocked: bool) -> Promise {
        let node = self.node.clone();
        future_to_promise(async move {
            node.block_relay(relay.parse().map_err(js_err)?, blocked).await.map_err(js_err)?;
            Ok(JsValue::UNDEFINED)
        })
    }

    /// Known peers and relays, to pass back as `options.state` next time.
    pub fn state(&self) -> Result<JsValue, JsValue> {
        let saved = Saved { peers: self.node.peer_book(), relays: self.node.relay_book() };
        let json = serde_json::to_string(&saved).map_err(js_err)?;
        js_sys::JSON::parse(&json)
    }

    pub fn shutdown(&self) -> Promise {
        let node = self.node.clone();
        future_to_promise(async move {
            node.shutdown().await;
            Ok(JsValue::UNDEFINED)
        })
    }
}

/// One message channel.
#[wasm_bindgen]
pub struct WasmChannel {
    peer: PeerId,
    protocol: String,
    reader: Rc<Mutex<ChannelReader>>,
    writer: Rc<Mutex<Option<ChannelWriter>>>,
    state: Rc<Mutex<tokio::sync::watch::Receiver<ChannelState>>>,
}

impl WasmChannel {
    fn new(channel: Channel) -> Self {
        let (peer, protocol, state) = (channel.peer(), channel.protocol().to_owned(), channel.state());
        let (reader, writer) = channel.split();
        let state = Rc::new(Mutex::new(state));
        Self { peer, protocol, reader: Rc::new(Mutex::new(reader)), writer: Rc::new(Mutex::new(Some(writer))), state }
    }
}

/// `"open"`, `"stalled"`, `"closed"`, or `"closed: <why>"`.
fn describe(state: &ChannelState) -> String {
    match state {
        ChannelState::Open => "open".into(),
        ChannelState::Stalled => "stalled".into(),
        ChannelState::Closed(None) => "closed".into(),
        ChannelState::Closed(Some(why)) => format!("closed: {why}"),
    }
}

#[wasm_bindgen]
impl WasmChannel {
    #[wasm_bindgen(getter)]
    pub fn peer(&self) -> String {
        self.peer.to_string()
    }

    #[wasm_bindgen(getter)]
    pub fn protocol(&self) -> String {
        self.protocol.clone()
    }

    /// Resolves to the next message, a number (messages the peer dropped before the next one,
    /// see `sendLatest`), or `undefined` once the peer closed its side.
    pub fn recv(&self) -> Promise {
        let reader = self.reader.clone();
        future_to_promise(async move {
            let mut reader = reader.lock().await;
            loop {
                match reader.recv_frame().await.map_err(js_err)? {
                    Some(libp2p_rtc::Frame::Data(message)) => return Ok(Uint8Array::from(message.as_slice()).into()),
                    Some(libp2p_rtc::Frame::Gap(lost)) => return Ok((lost as f64).into()),
                    Some(libp2p_rtc::Frame::Header(_)) => {} // only subscriptions have one
                    None => return Ok(JsValue::UNDEFINED),
                }
            }
        })
    }

    /// Queues `message` without waiting; when the peer is behind, the oldest unsent messages are
    /// dropped (live data). `false` if a `send` is waiting: don't mix the two on one channel.
    #[wasm_bindgen(js_name = sendLatest)]
    pub fn send_latest(&self, message: &[u8]) -> Result<bool, JsValue> {
        let Some(mut writer) = self.writer.try_lock() else { return Ok(false) };
        let writer = writer.as_mut().ok_or_else(|| js_err("channel is closed"))?;
        writer.send_latest(message).map_err(js_err)?;
        Ok(true)
    }

    /// Queues `message` now if the peer's window has room: `false` if it hasn't (or a `send` is
    /// waiting), and nothing is queued.
    #[wasm_bindgen(js_name = trySend)]
    pub fn try_send(&self, message: &[u8]) -> Result<bool, JsValue> {
        let Some(mut writer) = self.writer.try_lock() else { return Ok(false) };
        let writer = writer.as_mut().ok_or_else(|| js_err("channel is closed"))?;
        writer.try_send(message).map_err(js_err)
    }

    /// Resolves once `message` is queued, waiting for the peer's window.
    pub fn send(&self, message: Vec<u8>) -> Promise {
        let writer = self.writer.clone();
        future_to_promise(async move {
            let mut writer = writer.lock().await;
            writer.as_mut().ok_or_else(|| js_err("channel is closed"))?.send(&message).await.map_err(js_err)?;
            Ok(JsValue::UNDEFINED)
        })
    }

    /// Messages we may send before the peer's app reads some.
    #[wasm_bindgen(getter)]
    pub fn credit(&self) -> usize {
        self.writer.try_lock().and_then(|w| w.as_ref().map(ChannelWriter::credit)).unwrap_or(0)
    }

    /// Half-close once queued messages are out: we send nothing more.
    pub fn close(&self) -> Promise {
        let writer = self.writer.clone();
        future_to_promise(async move {
            if let Some(writer) = writer.lock().await.as_mut() {
                writer.close().await.map_err(js_err)?;
            }
            Ok(JsValue::UNDEFINED)
        })
    }

    /// Aborts both directions.
    pub fn reset(&self) {
        let writer = self.writer.clone();
        wasm_bindgen_futures::spawn_local(async move {
            if let Some(writer) = writer.lock().await.take() {
                writer.reset();
            }
        });
    }

    #[wasm_bindgen(getter)]
    pub fn state(&self) -> String {
        // Locked only while `stateChanged` waits, and then the state is about to be reported.
        self.state.try_lock().map_or_else(|| "open".into(), |s| describe(&s.borrow()))
    }

    /// Resolves to the next state (see `state`) once it changes.
    #[wasm_bindgen(js_name = stateChanged)]
    pub fn state_changed(&self) -> Promise {
        let state = self.state.clone();
        future_to_promise(async move {
            let mut state = state.lock().await;
            // An error means the driver is gone; the last state says how it ended.
            let _ = state.changed().await;
            Ok(describe(&state.borrow_and_update()).into())
        })
    }
}

/// A stream we publish (see `WasmNode::publish`).
#[wasm_bindgen]
pub struct WasmPublication {
    publication: Rc<Mutex<Option<Publication>>>,
    tickets: Rc<Mutex<tokio::sync::watch::Receiver<Ticket>>>,
    subscribers: Rc<Mutex<tokio::sync::watch::Receiver<HashSet<PeerId>>>>,
}

#[wasm_bindgen]
impl WasmPublication {
    /// The current ticket (`rts1.…`): what subscribers need.
    #[wasm_bindgen(getter)]
    pub fn ticket(&self) -> String {
        self.tickets.try_lock().map_or_else(String::new, |t| t.borrow().encode())
    }

    /// Resolves to the new ticket once the stream moves to other relays; to `undefined` once the
    /// stream has ended.
    #[wasm_bindgen(js_name = ticketChanged)]
    pub fn ticket_changed(&self) -> Promise {
        let tickets = self.tickets.clone();
        future_to_promise(async move {
            let mut tickets = tickets.lock().await;
            match tickets.changed().await {
                Ok(()) => Ok(tickets.borrow_and_update().encode().into()),
                Err(_) => Ok(JsValue::UNDEFINED),
            }
        })
    }

    /// Resolves to the subscribers' PeerIds (strings) once they change; to `undefined` once the
    /// stream has ended.
    #[wasm_bindgen(js_name = subscribersChanged)]
    pub fn subscribers_changed(&self) -> Promise {
        let subscribers = self.subscribers.clone();
        future_to_promise(async move {
            let mut subscribers = subscribers.lock().await;
            match subscribers.changed().await {
                Ok(()) => {
                    let peers: js_sys::Array = subscribers.borrow_and_update().iter().map(|p| JsValue::from(p.to_string())).collect();
                    Ok(peers.into())
                }
                Err(_) => Ok(JsValue::UNDEFINED),
            }
        })
    }

    /// Resolves once `frame` (at most 65508 bytes) is on its way to every subscriber.
    pub fn send(&self, frame: Vec<u8>) -> Promise {
        let publication = self.publication.clone();
        future_to_promise(async move {
            let mut publication = publication.lock().await;
            publication.as_mut().ok_or_else(|| js_err("the stream has ended"))?.send(&frame).await.map_err(js_err)?;
            Ok(JsValue::UNDEFINED)
        })
    }

    /// Resolves once the header (at most 65508 bytes) is on its way to the relays, which send it
    /// to each new subscriber first, and to current ones as it changes.
    #[wasm_bindgen(js_name = setHeader)]
    pub fn set_header(&self, header: Vec<u8>) -> Promise {
        let publication = self.publication.clone();
        future_to_promise(async move {
            let mut publication = publication.lock().await;
            publication.as_mut().ok_or_else(|| js_err("the stream has ended"))?.set_header(&header).await.map_err(js_err)?;
            Ok(JsValue::UNDEFINED)
        })
    }

    /// Ends the stream for its subscribers, after the frames already sent.
    pub fn close(&self) {
        let publication = self.publication.clone();
        wasm_bindgen_futures::spawn_local(async move {
            publication.lock().await.take();
        });
    }
}

/// A stream we listen to (see `WasmNode::subscribe`).
#[wasm_bindgen]
pub struct WasmSubscription {
    subscription: Rc<Mutex<Option<Subscription>>>,
    /// `close` while a `next` waits: that `next` drops the subscription.
    stop: Rc<tokio::sync::Notify>,
}

#[wasm_bindgen]
impl WasmSubscription {
    /// Resolves to the next frame (a `Uint8Array`), the number of frames lost before the next one
    /// (a `number`), the header (`{ header: Uint8Array }`), or `undefined` once the publisher
    /// ended the stream. Rejects if it broke.
    pub fn next(&self) -> Promise {
        let (subscription, stop) = (self.subscription.clone(), self.stop.clone());
        future_to_promise(async move {
            let mut subscription = subscription.lock().await;
            let Some(current) = subscription.as_mut() else { return Ok(JsValue::UNDEFINED) };
            let next = tokio::select! {
                next = current.next() => next,
                _ = stop.notified() => None,
            };
            if next.is_none() {
                subscription.take();
            }
            match next {
                Some(Ok(Frame::Data(data))) => Ok(Uint8Array::from(data.as_slice()).into()),
                Some(Ok(Frame::Gap(lost))) => Ok((lost as f64).into()),
                Some(Ok(Frame::Header(header))) => {
                    let object = js_sys::Object::new();
                    js_sys::Reflect::set(&object, &"header".into(), &Uint8Array::from(header.as_slice()))?;
                    Ok(object.into())
                }
                Some(Err(e)) => Err(js_err(e)),
                None => Ok(JsValue::UNDEFINED),
            }
        })
    }

    /// Stops listening.
    pub fn close(&self) {
        match self.subscription.try_lock() {
            Some(mut subscription) => drop(subscription.take()),
            None => self.stop.notify_one(),
        }
    }
}
