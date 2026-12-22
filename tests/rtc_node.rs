//! rtc-node end to end: two processes on loopback, driven over WebSockets like an app would,
//! and the admin API turning on relaying.
#![cfg(feature = "node")]

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

const T: Duration = Duration::from_secs(20);
const ECHO: &str = "/test/echo/1";

struct NodeProc {
    child: std::process::Child,
    ws: SocketAddr,
    dir: PathBuf,
}

impl NodeProc {
    fn start(name: &str) -> Self {
        Self::start_with(name, &[])
    }

    fn start_with(name: &str, extra: &[&str]) -> Self {
        Self::start_prepared(name, extra, |_| {})
    }

    /// Like `start_with`, with `prepare` filling the fresh state dir first.
    fn start_prepared(name: &str, extra: &[&str], prepare: impl FnOnce(&std::path::Path)) -> Self {
        let ws = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        let dir = std::env::temp_dir().join(format!("rtc-node-test-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        prepare(&dir);
        let child = std::process::Command::new(env!("CARGO_BIN_EXE_rtc-node"))
            .args(["--state-dir", dir.to_str().unwrap(), "--ws-listen", &ws.to_string()])
            .args(["--listen", "/ip4/127.0.0.1/tcp/0", "--dns", "false", "--auto-relay", "false"])
            .args(["--upnp", "false", "--mdns", "false", "--mesh-peers", "0"])
            .args(extra)
            .spawn()
            .unwrap();
        Self { child, ws, dir }
    }
}

impl Drop for NodeProc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

type Ws = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

struct Client {
    ws: Ws,
    /// Messages read while looking for something else.
    seen: VecDeque<Message>,
    next_id: u64,
}

/// `query`: `?…` for /v1, or a path such as `/v2`.
async fn connect(addr: SocketAddr, query: &str) -> Result<Ws, tokio_tungstenite::tungstenite::Error> {
    let path = if query.starts_with('/') { query.to_owned() } else { format!("/v1{query}") };
    tokio_tungstenite::connect_async(format!("ws://{addr}{path}")).await.map(|(ws, _)| ws)
}

impl Client {
    /// Connects once the node is up.
    async fn new(addr: SocketAddr, query: &str) -> Client {
        let ws = timeout(T, async {
            loop {
                match connect(addr, query).await {
                    Ok(ws) => return ws,
                    Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                }
            }
        })
        .await
        .expect("node never came up");
        Client { ws, seen: VecDeque::new(), next_id: 1 }
    }

    async fn next(&mut self, mut wanted: impl FnMut(&Message) -> bool) -> Message {
        if let Some(i) = self.seen.iter().position(&mut wanted) {
            return self.seen.remove(i).unwrap();
        }
        timeout(T, async {
            loop {
                let message = self.ws.next().await.expect("connection ended").expect("websocket error");
                if wanted(&message) {
                    return message;
                }
                self.seen.push_back(message);
            }
        })
        .await
        .expect("timed out waiting for a message")
    }

    async fn event(&mut self, ev: &str, ch: Option<u64>) -> Value {
        let message = self
            .next(|m| {
                let Message::Text(t) = m else { return false };
                let v: Value = serde_json::from_str(t).unwrap();
                v["ev"] == ev && ch.is_none_or(|ch| v["ch"] == ch)
            })
            .await;
        serde_json::from_str(message.to_text().unwrap()).unwrap()
    }

    async fn request(&mut self, request: Value) -> Value {
        let reply = self.try_request(request.clone()).await;
        assert!(reply.get("err").is_none(), "{request} failed: {reply}");
        reply["ok"].clone()
    }

    /// The whole reply: `ok` or `err`.
    async fn try_request(&mut self, mut request: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        request["id"] = json!(id);
        self.ws.send(Message::Text(request.to_string().into())).await.unwrap();
        let message = self
            .next(|m| matches!(m, Message::Text(t) if serde_json::from_str::<Value>(t).unwrap()["id"] == id))
            .await;
        serde_json::from_str(message.to_text().unwrap()).unwrap()
    }

    async fn send(&mut self, ch: u64, payload: &[u8]) {
        let mut frame = (ch as u32).to_be_bytes().to_vec();
        frame.extend_from_slice(payload);
        self.ws.send(Message::Binary(frame.into())).await.unwrap();
    }

    async fn data(&mut self, ch: u64) -> Vec<u8> {
        let message = self.next(|m| matches!(m, Message::Binary(b) if b[..4] == (ch as u32).to_be_bytes())).await;
        message.into_data()[4..].to_vec()
    }
}

/// A plain HTTP/1.1 request; returns the status code and JSON body.
async fn http(addr: SocketAddr, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
    http_as(addr, &addr.to_string(), None, method, path, body).await
}

/// Like `http`, with a browser's Host and Origin headers.
async fn http_as(addr: SocketAddr, host: &str, origin: Option<&str>, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let body = body.map(|b| b.to_string()).unwrap_or_default();
    let origin = origin.map(|o| format!("Origin: {o}\r\n")).unwrap_or_default();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {host}\r\n{origin}Connection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    timeout(T, stream.read_to_string(&mut response)).await.unwrap().unwrap();
    let status = response[9..12].parse().unwrap();
    let body = response.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or_default();
    (status, serde_json::from_str(body).unwrap_or(Value::Null))
}

#[tokio::test(flavor = "multi_thread")]
async fn apps_talk_through_two_nodes_and_admin_turns_on_relaying() {
    let (a, b) = (NodeProc::start("a"), NodeProc::start("b"));
    let (mut wa, mut wb) = (Client::new(a.ws, "").await, Client::new(b.ws, "").await);
    let a_hello = wa.request(json!({ "op": "hello", "version": 1 })).await;
    let b_hello = wb.request(json!({ "op": "hello", "version": 1 })).await;
    assert_eq!(a_hello["limits"]["window"], 16);
    assert_eq!(a_hello["limits"]["windowBytes"], 4 * 1024 * 1024);

    wb.request(json!({ "op": "register", "protocol": ECHO })).await;
    // A knows only B's id and hint, as an app would from wherever B published it.
    let b_hint = wb.request(json!({ "op": "get_node_hint" })).await["hint"].clone();
    assert!(b_hint.as_str().unwrap().starts_with("rtc1."));
    assert_eq!(b_hello["hint"].as_str().map(|h| &h[..5]), Some("rtc1."));
    let opened = wa.request(json!({ "op": "open", "peer": b_hello["peerId"], "protocol": ECHO, "hint": b_hint, "purpose": "echo test" })).await;
    let ch_a = opened["ch"].as_u64().unwrap();
    assert_eq!(wa.event("credit", Some(ch_a)).await["messages"], 16);
    let incoming = wb.event("incoming", None).await;
    assert_eq!((&incoming["peer"], incoming["protocol"].as_str()), (&a_hello["peerId"], Some(ECHO)));
    let ch_b = incoming["ch"].as_u64().unwrap();

    assert_eq!(http(a.ws, "GET", "/admin", None).await.1["channels"], 1, "auto-update waits for this");
    // The channel's protocol and the app's purpose show on B's connections, and in the graph.
    let status = wa.request(json!({ "op": "status" })).await;
    let to_b = status["connections"].as_array().unwrap().iter().find(|c| c["peer"] == b_hello["peerId"]).unwrap().clone();
    let purposes: Vec<&str> = to_b["purposes"].as_array().unwrap().iter().filter_map(Value::as_str).collect();
    assert!(purposes.contains(&"echo test") && purposes.contains(&ECHO), "{purposes:?}");
    let svg = wa.request(json!({ "op": "graph" })).await["svg"].as_str().unwrap().to_owned();
    assert!(svg.starts_with("<svg") && svg.contains("echo test"));
    wa.send(ch_a, b"ping").await;
    assert_eq!(wb.data(ch_b).await, b"ping");
    wb.send(ch_b, b"pong").await;
    assert_eq!(wa.data(ch_a).await, b"pong");
    // Credit comes back once the message is in the channel's window.
    assert_eq!(wa.event("credit", Some(ch_a)).await["messages"], 1);

    wa.request(json!({ "op": "close", "ch": ch_a })).await;
    wb.event("eof", Some(ch_b)).await;
    wb.request(json!({ "op": "close", "ch": ch_b })).await;
    wa.event("eof", Some(ch_a)).await;
    assert_eq!(wa.event("closed", Some(ch_a)).await["error"], Value::Null);
    assert_eq!(wb.event("closed", Some(ch_b)).await["error"], Value::Null);

    assert_eq!(http(a.ws, "GET", "/admin", None).await.1["channels"], 0);
    let status = wa.request(json!({ "op": "status" })).await;
    assert!(status["connections"].as_array().unwrap().iter().any(|c| c["peer"] == b_hello["peerId"]));

    // A live channel: B's sends never wait. It stays open across A's restart below.
    wb.request(json!({ "op": "register", "protocol": "/test/live/1", "framing": "live" })).await;
    let live_a = wa.request(json!({ "op": "open", "peer": b_hello["peerId"], "protocol": "/test/live/1" })).await["ch"].as_u64().unwrap();
    let incoming = wb.event("incoming", None).await;
    assert_eq!(incoming["framing"], "live");
    let live_b = incoming["ch"].as_u64().unwrap();
    wb.send(live_b, b"now").await;
    assert_eq!(wa.data(live_a).await, b"now");

    // Blocking a relay from the admin API: it shows in the relay book, and unblocking undoes it.
    let some_relay = libp2p_rtc::PeerId::random().to_string();
    let some_relay = some_relay.as_str();
    assert_eq!(http(a.ws, "POST", &format!("/admin/relays/{some_relay}/block"), None).await.0, 204);
    let book = http(a.ws, "GET", "/admin", None).await.1["relayBook"].clone();
    let entry = book.as_array().unwrap().iter().find(|r| r["id"] == some_relay).expect("in the book").clone();
    assert_eq!((entry["blocked"].clone(), entry["standing"].clone()), (json!(true), json!("blocked")));
    assert_eq!(http(a.ws, "DELETE", &format!("/admin/relays/{some_relay}/block"), None).await.0, 204);
    let book = http(a.ws, "GET", "/admin", None).await.1["relayBook"].clone();
    assert!(book.as_array().unwrap().iter().any(|r| r["id"] == some_relay && r["blocked"] == false));
    assert_eq!(http(a.ws, "POST", "/admin/relays/nonsense/block", None).await.0, 400);

    // Anything before hello ends the session.
    let mut rude = Client::new(a.ws, "").await;
    rude.ws.send(Message::Text(json!({ "id": 1, "op": "status" }).to_string().into())).await.unwrap();
    let close = rude.next(|m| matches!(m, Message::Close(_))).await;
    assert!(matches!(close, Message::Close(Some(f)) if u16::from(f.code) == 1008));

    // Admin: turn on relaying and require a token. The node restarts; sessions are told so.
    let (code, shown) = http(a.ws, "GET", "/admin", None).await;
    assert_eq!(code, 200);
    assert!(shown["balances"].is_object() && shown["status"]["connections"].is_array());
    let mut page = tokio::net::TcpStream::connect(a.ws).await.unwrap();
    page.write_all(format!("GET /admin/graph HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n", a.ws).as_bytes()).await.unwrap();
    let mut html = String::new();
    page.read_to_string(&mut html).await.unwrap();
    assert!(html.starts_with("HTTP/1.1 200") && html.contains("rtc-node connections"));
    let mut page = tokio::net::TcpStream::connect(a.ws).await.unwrap();
    page.write_all(format!("GET / HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n", a.ws).as_bytes()).await.unwrap();
    let mut html = String::new();
    page.read_to_string(&mut html).await.unwrap();
    assert!(html.starts_with("HTTP/1.1 200") && html.contains("/admin/graph.svg"));
    let mut page = tokio::net::TcpStream::connect(a.ws).await.unwrap();
    page.write_all(format!("GET /admin/graph.svg HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n", a.ws).as_bytes()).await.unwrap();
    let mut svg = String::new();
    page.read_to_string(&mut svg).await.unwrap();
    assert!(svg.starts_with("HTTP/1.1 200") && svg.contains("image/svg+xml") && svg.contains("</svg>"));
    assert!(shown["options"].as_array().unwrap().iter().any(|o| o["key"] == "is-relay" && o["kind"] == "bool"));
    // A page on a name that resolves to us (DNS rebinding) is cross-origin, however it looks.
    let rebound = format!("evil.example:{}", a.ws.port());
    let (code, _) = http_as(a.ws, &rebound, Some(&format!("http://{rebound}")), "PATCH", "/admin/config", Some(json!({ "is-relay": true }))).await;
    assert_eq!(code, 403);
    assert_eq!(shown["effective"]["auto-relay"], false, "flags show up as effective");
    let (code, bad) = http(a.ws, "PATCH", "/admin/config", Some(json!({ "no-such-option": 1 }))).await;
    assert_eq!(code, 400, "{bad}");
    let change = json!({ "is-relay": true, "max-circuits": 7, "token": "s3cret", "auto-relay": true });
    // The UI's own request: same origin, on an IP address.
    let own = format!("http://{}", a.ws);
    let (code, changed) = http_as(a.ws, &a.ws.to_string(), Some(&own), "PATCH", "/admin/config", Some(change)).await;
    assert_eq!(code, 200, "{changed}");
    assert_eq!(changed["overriddenByFlags"], json!(["auto-relay"]));
    let close = wa.next(|m| matches!(m, Message::Close(_))).await;
    assert!(matches!(close, Message::Close(Some(f)) if u16::from(f.code) == 1012));
    // B hears that A is restarting at once, not after a minute of trying to resume.
    let closed = tokio::time::timeout(Duration::from_secs(5), wb.event("closed", Some(live_b))).await.expect("told at once");
    assert_eq!(closed["error"]["code"], "peer_restarting");

    let mut wa = Client::new(a.ws, "?token=s3cret").await;
    let again = wa.request(json!({ "op": "hello", "version": 1 })).await;
    assert_eq!(again["peerId"], a_hello["peerId"], "same identity after the restart");
    assert!(connect(a.ws, "").await.is_err(), "the token is required now");
    let (_, shown) = http(a.ws, "GET", "/admin", None).await;
    assert_eq!(shown["effective"]["is-relay"], true);
    assert_eq!(shown["effective"]["max-circuits"], 7);
    assert_eq!(shown["effective"]["auto-relay"], false);
    let file: Value = serde_json::from_slice(&std::fs::read(a.dir.join("config.json")).unwrap()).unwrap();
    assert_eq!(file["is-relay"], true);
}

/// Waits for `n` frames of send credit on `ch`, however the node batches them.
async fn credits(client: &mut Client, ch: u64, n: u64) {
    let mut got = 0;
    while got < n {
        got += client.event("credit", Some(ch)).await["messages"].as_u64().unwrap();
    }
    assert_eq!(got, n);
}

#[tokio::test(flavor = "multi_thread")]
async fn receive_credit_makes_the_peer_wait_for_a_slow_client() {
    let (a, b) = (NodeProc::start("credit-a"), NodeProc::start("credit-b"));
    let (mut wa, mut wb) = (Client::new(a.ws, "").await, Client::new(b.ws, "").await);
    let a_hello = wa.request(json!({ "op": "hello", "version": 1 })).await;
    let b_hello = wb.request(json!({ "op": "hello", "version": 1, "recvCredit": true })).await;
    assert_eq!((&a_hello["limits"]["recvCredit"], &b_hello["limits"]["recvCredit"]), (&Value::Null, &json!(true)));
    wb.request(json!({ "op": "register", "protocol": ECHO })).await;
    let opened = wa.request(json!({ "op": "open", "peer": b_hello["peerId"], "protocol": ECHO, "hint": b_hello["hint"] })).await;
    let ch_a = opened["ch"].as_u64().unwrap();
    let ch_b = wb.event("incoming", None).await["ch"].as_u64().unwrap();
    // Credit only comes back: a fresh channel has its whole window. A's session never asked.
    assert_eq!(wb.try_request(json!({ "op": "credit", "ch": ch_b, "messages": 1 })).await["err"]["code"], "bad_request");
    assert_eq!(wa.try_request(json!({ "op": "credit", "ch": ch_a, "messages": 1 })).await["err"]["code"], "bad_request");

    // A sends three windows. B's client gets the first; the second waits unread in the channel's
    // window, so the third never enters it and its credit doesn't come back.
    credits(&mut wa, ch_a, 16).await;
    for i in 0..48u8 {
        if i > 0 && i % 16 == 0 {
            credits(&mut wa, ch_a, 16).await;
        }
        wa.send(ch_a, &[i]).await;
    }
    for i in 0..16u8 {
        assert_eq!(wb.data(ch_b).await, [i]);
    }
    let quiet = Duration::from_millis(500);
    while let Ok(message) = timeout(quiet, wb.ws.next()).await {
        assert!(!matches!(message, Some(Ok(Message::Binary(_)))), "a frame without receive credit");
    }
    while let Ok(message) = timeout(quiet, wa.ws.next()).await {
        let text = message.unwrap().unwrap().into_text().unwrap();
        assert_ne!(serde_json::from_str::<Value>(&text).unwrap()["ev"], "credit", "credit for a message the peer has no room for");
    }

    // /admin/flow shows where it waits: A's window is full; B holds a window its client hasn't read.
    let channel = |flow: &Value| flow["channels"].as_array().unwrap().iter().find(|c| c["protocol"] == ECHO).cloned().unwrap();
    let (_, flow_a) = http(a.ws, "GET", "/admin/flow", None).await;
    let (_, flow_b) = http(b.ws, "GET", "/admin/flow", None).await;
    let (ca, cb) = (channel(&flow_a), channel(&flow_b));
    assert_eq!((&ca["unacked"], &ca["opener"], &ca["state"]), (&json!(16), &json!(true), &json!("open")), "{flow_a}");
    assert_eq!((&cb["unread"], &cb["unread_bytes"], &cb["unacked"]), (&json!(16), &json!(16), &json!(0)), "{flow_b}");
    assert_eq!(flow_b["sessions"][0]["recvCredit"], true);
    assert_eq!(flow_a["sessions"][0]["recvCredit"], false);
    assert_eq!(flow_a["replicate"]["streams"], json!([]), "a node that may relay has the queues, empty");

    // B's client returns credit as it reads, and everything moves again.
    for window in 1..3u8 {
        wb.request(json!({ "op": "credit", "ch": ch_b, "messages": 16 })).await;
        for i in 0..16 {
            assert_eq!(wb.data(ch_b).await, [window * 16 + i]);
        }
    }
    credits(&mut wa, ch_a, 16).await;
}

fn hint_addrs(hint: &Value) -> Vec<String> {
    let (_, addrs) = libp2p_rtc::decode_hint(hint.as_str().unwrap()).unwrap();
    addrs.iter().map(ToString::to_string).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn v2_sessions_choose_identities_and_tor() {
    let (a, b) = (NodeProc::start("v2a"), NodeProc::start("v2b"));
    let (mut wa, mut wb) = (Client::new(a.ws, "/v2").await, Client::new(b.ws, "/v2").await);

    // The version must match the endpoint, and a session needs at least one identity.
    let wrong = wa.try_request(json!({ "op": "hello", "version": 1 })).await;
    assert_eq!(wrong["err"]["code"], "bad_request");
    let mut none = Client::new(a.ws, "/v2").await;
    let none = none.try_request(json!({ "op": "hello", "version": 2, "regular": false })).await;
    assert_eq!(none["err"]["code"], "bad_request");

    // A: the regular identity without Tor, plus an onion-only one.
    let a_hello = wa.request(json!({ "op": "hello", "version": 2, "regular": { "tor": false }, "onionOnly": true })).await;
    let (regular, onion) = (&a_hello["regular"], &a_hello["onion"]);
    assert_eq!(a_hello["limits"]["window"], 16);
    assert_ne!(regular["peerId"], onion["peerId"], "the onion identity is its own");
    assert!(hint_addrs(&regular["hint"]).iter().all(|a| !a.starts_with("/onion3/")), "{regular}");
    let onion_addrs = hint_addrs(&onion["hint"]);
    assert!(!onion_addrs.is_empty() && onion_addrs.iter().all(|a| a.starts_with("/onion3/")), "{onion_addrs:?}");
    assert_eq!(wa.request(json!({ "op": "get_node_hint" })).await["onion"]["peerId"], onion["peerId"]);
    wa.request(json!({ "op": "register", "protocol": ECHO })).await;

    // B: the default, the regular identity with Tor.
    let b_hello = wb.request(json!({ "op": "hello", "version": 2 })).await;
    assert_eq!(b_hello["onion"], Value::Null);
    assert!(hint_addrs(&b_hello["regular"]["hint"]).iter().any(|a| a.starts_with("/onion3/")));

    // A's regular hint has no onion address, so B can't insist on Tor; the clearnet works.
    let open = json!({ "op": "open", "peer": regular["peerId"], "protocol": ECHO, "hint": regular["hint"], "tor": "only" });
    assert_eq!(wb.try_request(open).await["err"]["code"], "dial_failed");
    let opened = wb.request(json!({ "op": "open", "peer": regular["peerId"], "protocol": ECHO, "hint": regular["hint"] })).await;
    let incoming = wa.event("incoming", None).await;
    assert_eq!((incoming["as"].as_str(), &incoming["peer"]), (Some("regular"), &b_hello["regular"]["peerId"]));
    wb.send(opened["ch"].as_u64().unwrap(), b"hi").await;
    assert_eq!(wa.data(incoming["ch"].as_u64().unwrap()).await, b"hi");

    // A can't ask for what its identities don't have.
    let open = |tor: &str, ident: &str| json!({ "op": "open", "peer": b_hello["regular"]["peerId"], "protocol": ECHO, "tor": tor, "as": ident });
    assert_eq!(wa.try_request(open("only", "regular")).await["err"]["code"], "tor_policy");
    assert_eq!(wa.try_request(open("never", "onion")).await["err"]["code"], "tor_policy");
    let status = wa.request(json!({ "op": "status", "as": "onion" })).await;
    assert_eq!(status["peer_id"], onion["peerId"]);

    // An onion-only session on B: no regular identity, so no node events and no regular hint.
    let mut wo = Client::new(b.ws, "/v2").await;
    let o_hello = wo.request(json!({ "op": "hello", "version": 2, "regular": false, "onionOnly": true })).await;
    assert_eq!(o_hello["regular"], Value::Null);
    let reply = wo.try_request(json!({ "op": "open", "peer": regular["peerId"], "protocol": ECHO, "as": "regular" })).await;
    assert_eq!(reply["err"]["code"], "tor_policy");
}

/// A WebSocket to `path` with an `Origin` header (`None`: a native program, which sends none).
async fn ws_with_origin(addr: SocketAddr, path: &str, origin: Option<&str>) -> Result<Ws, tokio_tungstenite::tungstenite::Error> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let mut request = format!("ws://{addr}{path}").into_client_request().unwrap();
    if let Some(origin) = origin {
        request.headers_mut().insert("origin", origin.parse().unwrap());
    }
    tokio_tungstenite::connect_async(request).await.map(|(ws, _)| ws)
}

async fn v3_client(addr: SocketAddr, origin: Option<&str>) -> Client {
    Client { ws: ws_with_origin(addr, "/v3", origin).await.unwrap(), seen: VecDeque::new(), next_id: 1 }
}

/// An HTTP request as the browser on this machine sends it; returns status, headers and body.
async fn browser(addr: SocketAddr, method: &str, path: &str, form: Option<&str>) -> (u16, String, String) {
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let body = form.unwrap_or_default();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    timeout(T, stream.read_to_string(&mut response)).await.unwrap().unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap_or((&response, ""));
    (head[9..12].parse().unwrap(), head.to_owned(), body.to_owned())
}

/// Opens a `ui` challenge's page and clicks `decision`; returns the response.
async fn decide(addr: SocketAddr, ui: &Value, decision: &str) -> (u16, String, String) {
    let path = ui.as_str().unwrap().split_once(&addr.to_string()).unwrap().1.to_owned();
    let (status, head, page) = browser(addr, "GET", &path, None).await;
    assert_eq!(status, 200, "{page}");
    assert!(head.to_lowercase().contains("frame-ancestors 'none'"), "never in a frame: {head}");
    let csrf = page.split("name=csrf value='").nth(1).unwrap().split('\'').next().unwrap().to_owned();
    browser(addr, "POST", &path, Some(&format!("decision={decision}&csrf={csrf}"))).await
}

const APP_ORIGIN: &str = "http://localhost:5173";

fn v3_hello(auth: Value) -> Value {
    json!({ "op": "hello", "version": 3, "regular": { "tor": false }, "app": "Echo", "auth": auth,
            "scopes": { "protocols": ["/test/"], "status": false } })
}

#[tokio::test(flavor = "multi_thread")]
async fn v3_asks_the_user_and_keeps_apps_to_their_scopes() {
    let a = NodeProc::start("v3popup");
    Client::new(a.ws, "/v2").await; // up
    // v2 keeps to --allow-origin: a page, even one on this machine, isn't let in.
    assert!(ws_with_origin(a.ws, "/v2", Some(APP_ORIGIN)).await.is_err());

    // v3 lets the page in, but it can do nothing until the user allows it.
    let mut app = v3_client(a.ws, Some(APP_ORIGIN)).await;
    let challenge = app.request(v3_hello(Value::Null)).await["challenge"].clone();
    assert!(challenge.get("fs").is_none(), "pages can't read files: {challenge}");
    assert_eq!(app.try_request(json!({ "op": "status" })).await["err"]["code"], "unauthorized");
    assert_eq!(decide(a.ws, &challenge["ui"], "approve").await.0, 200);
    let granted = app.event("auth", None).await;
    assert_eq!(granted["granted"], true);
    let token = granted["token"].as_str().unwrap().to_owned();
    assert!(granted["hello"]["regular"]["peerId"].is_string());

    // Within its scopes only.
    app.request(json!({ "op": "register", "protocol": "/test/echo/1" })).await;
    assert_eq!(app.try_request(json!({ "op": "register", "protocol": "/other/1" })).await["err"]["code"], "forbidden");
    assert_eq!(app.try_request(json!({ "op": "status" })).await["err"]["code"], "forbidden");

    // The token works next time, from the same origin only.
    let mut again = v3_client(a.ws, Some(APP_ORIGIN)).await;
    let hello = again.request(v3_hello(json!({ "token": token }))).await;
    assert_eq!(hello["grant"]["scopes"]["protocols"], json!(["/test/"]));
    let mut elsewhere = v3_client(a.ws, Some("http://evil.example")).await;
    let reply = elsewhere.request(v3_hello(json!({ "token": token }))).await;
    assert_eq!(reply["rejected"], "the token is for another origin");

    // Revoking the grant closes its sessions.
    let (_, grants) = http(a.ws, "GET", "/admin/grants", None).await;
    let id = grants[0]["id"].as_str().unwrap().to_owned();
    assert!(grants[0].get("tokenSha256").is_some() && grants[0].get("token").is_none());
    assert_eq!(http(a.ws, "DELETE", &format!("/admin/grants/{id}"), None).await.0, 204);
    let closed = again.next(|m| matches!(m, Message::Close(_))).await;
    assert!(matches!(closed, Message::Close(Some(ref f)) if u16::from(f.code) == 1008), "{closed:?}");

    // Opaque origins all look alike: refused, even with a token.
    let mut opaque = v3_client(a.ws, Some("null")).await;
    assert_eq!(opaque.try_request(v3_hello(json!({ "token": token }))).await["err"]["code"], "forbidden");

    // Denying closes the asking session.
    let mut denied = v3_client(a.ws, Some(APP_ORIGIN)).await;
    let challenge = denied.request(v3_hello(Value::Null)).await["challenge"].clone();
    decide(a.ws, &challenge["ui"], "deny").await;
    assert_eq!(denied.event("auth", None).await["granted"], false);
}

#[tokio::test(flavor = "multi_thread")]
async fn v3_redirect_flow_trades_a_code_for_the_token() {
    let a = NodeProc::start("v3redirect");
    Client::new(a.ws, "/v2").await; // up
    let mut app = v3_client(a.ws, Some(APP_ORIGIN)).await;
    let mut hello = v3_hello(Value::Null);
    hello["returnTo"] = json!("http://evil.example/cb");
    hello["state"] = json!("xyz");
    assert_eq!(app.try_request(hello.clone()).await["err"]["code"], "bad_request", "returnTo on another origin");

    let mut app = v3_client(a.ws, Some(APP_ORIGIN)).await;
    hello["returnTo"] = json!(format!("{APP_ORIGIN}/call"));
    let challenge = app.request(hello).await["challenge"].clone();
    let (status, head, _) = decide(a.ws, &challenge["ui"], "approve").await;
    assert_eq!(status, 303);
    let location = head.lines().find_map(|l| l.strip_prefix("location: ").or_else(|| l.strip_prefix("Location: "))).unwrap();
    assert!(location.starts_with(&format!("{APP_ORIGIN}/call#rtc-code=")) && location.ends_with("&state=xyz"), "{location}");
    let code = location.split("rtc-code=").nth(1).unwrap().split('&').next().unwrap();

    // The page, back after the redirect, trades the code for the token.
    let mut back = v3_client(a.ws, Some(APP_ORIGIN)).await;
    let hello = back.request(v3_hello(json!({ "code": code }))).await;
    assert!(hello["token"].is_string() && hello["grant"].is_object(), "{hello}");
    let mut replay = v3_client(a.ws, Some(APP_ORIGIN)).await;
    assert_eq!(replay.request(v3_hello(json!({ "code": code }))).await["rejected"], "unknown or used code");
}

#[tokio::test(flavor = "multi_thread")]
async fn v3_native_programs_prove_they_can_read_the_cookie() {
    use hmac::{Hmac, KeyInit, Mac};
    let a = NodeProc::start("v3fs");
    Client::new(a.ws, "/v2").await; // up
    let proof = |cookie: &[u8], label: &str, node: &[u8], client: &[u8]| {
        let mut mac = Hmac::<sha2::Sha256>::new_from_slice(cookie).unwrap();
        mac.update(label.as_bytes());
        mac.update(node);
        mac.update(client);
        data_encoding::HEXLOWER.encode(&mac.finalize().into_bytes())
    };
    let client_nonce = [7u8; 32];
    let mut program = v3_client(a.ws, None).await;
    let reply = program.request(v3_hello(json!({ "fsNonce": data_encoding::HEXLOWER.encode(&client_nonce) }))).await;
    let fs = &reply["challenge"]["fs"];
    let cookie = std::fs::read(fs["path"].as_str().unwrap()).unwrap();
    let node_nonce = data_encoding::HEXLOWER.decode(fs["nonce"].as_str().unwrap().as_bytes()).unwrap();
    assert_eq!(fs["proof"], proof(&cookie, "libp2p-rtc node", &node_nonce, &client_nonce), "the node knows the cookie");

    let wrong = program.try_request(json!({ "op": "auth", "fs": { "proof": "00" } })).await;
    assert_eq!(wrong["err"]["code"], "unauthorized");
    let ok = program.request(json!({ "op": "auth", "fs": { "proof": proof(&cookie, "libp2p-rtc client", &node_nonce, &client_nonce) } })).await;
    assert_eq!(ok["grant"]["scopes"]["protocols"], json!(["/"]), "reading the cookie means every scope");
    program.request(json!({ "op": "status" })).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn v3_the_nodes_own_token_allows_everything() {
    // Like Spore: it starts its own node with --token and says hello with it.
    let a = NodeProc::start_with("v3master", &["--token", "s3cret"]);
    let mut app = Client { ws: timeout(T, async {
        loop {
            match ws_with_origin(a.ws, "/v3", Some("tauri://localhost")).await {
                Ok(ws) => return ws,
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    }).await.unwrap(), seen: VecDeque::new(), next_id: 1 };
    let hello = json!({ "op": "hello", "version": 3, "regular": false, "onionOnly": true, "app": "Spore",
                        "scopes": { "protocols": ["/spore/"], "status": true }, "auth": { "token": "s3cret" } });
    let ok = app.request(hello).await;
    assert_eq!(ok["grant"]["scopes"]["protocols"], json!(["/"]));
    assert!(ok["onion"]["peerId"].is_string() && ok["regular"].is_null());
    app.request(json!({ "op": "register", "protocol": "/anything/1" })).await;
    app.request(json!({ "op": "status" })).await;
    // A wrong token gets a challenge, not the node.
    let mut wrong = v3_client(a.ws, Some("tauri://localhost")).await;
    let reply = wrong.request(json!({ "op": "hello", "version": 3, "auth": { "token": "nope" } })).await;
    assert_eq!(reply["rejected"], "unknown token");
}

/// Lag watching end to end (plans/lag-watching.md): a node probes the peer it knows, and its
/// report reaches a collector (over TCP here; nodes use Tor) and shows in its figures.
#[tokio::test(flavor = "multi_thread")]
async fn probes_reach_the_collector_as_anonymous_reports() {
    // The collector: its binary next to ours, (re)built every run; `cargo test` doesn't build it,
    // and one restored from a cache can be stale (linked against libraries no longer there).
    let exe = std::path::Path::new(env!("CARGO_BIN_EXE_rtc-node")).with_file_name(format!("rtc-collector{}", std::env::consts::EXE_SUFFIX));
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let release = exe.components().any(|c| c.as_os_str() == "release");
    let built = std::process::Command::new(cargo).args(["build", "-p", "rtc-collector"]).args(release.then_some("--release")).status().unwrap();
    assert!(built.success(), "building rtc-collector");
    let free = || std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let (intake, web) = (free(), free());
    let dir = std::env::temp_dir().join(format!("rtc-collector-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    struct Kill(std::process::Child, PathBuf);
    impl Drop for Kill {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
            let _ = std::fs::remove_dir_all(&self.1);
        }
    }
    let _collector = Kill(
        std::process::Command::new(&exe)
            .args(["--state-dir", dir.to_str().unwrap(), "--offline", "--tcp-listen", &intake.to_string()])
            .args(["--http-listen", &web.to_string(), "--difficulty", "8", "--roll-up-secs", "1"])
            .spawn()
            .unwrap(),
        dir,
    );

    // The buddy, and a node that knows it (its peers.json) and nobody else.
    let buddy = NodeProc::start_with("lag-buddy", &["--probe", "false"]);
    let mut shown = Value::Null;
    for _ in 0..100 {
        shown = http_try(buddy.ws, "/admin").await;
        if shown["addrs"].as_array().is_some_and(|a| !a.is_empty()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let peer = shown["status"]["peer_id"].as_str().unwrap().to_owned();
    let addrs: Vec<String> = shown["addrs"].as_array().unwrap().iter().map(|a| a.as_str().unwrap().to_owned()).collect();
    let book = json!({ "peers": { peer.clone(): { "addrs": addrs, "last_seen": 0 } } });
    let collector = intake.to_string();
    let args = ["--collector", &collector, "--probe-interval-secs", "2", "--report-interval-secs", "1", "--report-difficulty", "8"];
    let prober = NodeProc::start_prepared("lag-prober", &args, |dir| std::fs::write(dir.join("peers.json"), book.to_string()).unwrap());

    // Its own view first, then the collector's.
    let mut probes = Value::Null;
    for _ in 0..300 {
        probes = http_try(prober.ws, "/admin/probes").await;
        if probes["probes"].as_array().is_some_and(|p| !p.is_empty()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let first = &probes["probes"][0]["probe"];
    assert_eq!(first["path"], "direct", "{probes}");
    assert!(first["rtt_median_ms"].as_f64().is_some() && first["error"].is_null(), "{probes}");
    assert!(!probes.to_string().contains(&peer), "the buddy isn't named, even locally");

    let mut figures = Value::Null;
    for _ in 0..300 {
        figures = http_try(web, "/api/hourly?dim=path&days=1").await;
        if figures.as_array().is_some_and(|f| f.iter().any(|h| h["key"] == "direct")) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let direct = figures.as_array().and_then(|f| f.iter().find(|h| h["key"] == "direct")).unwrap_or_else(|| panic!("{figures}"));
    assert!(direct["probes"].as_u64().unwrap() >= 1 && direct["rtt_med"].as_f64().is_some(), "{direct}");
    let page = http_text(web, "/").await;
    assert!(page.contains("Round-trip time by path") && page.contains("<svg"), "{page}");
}

/// GET `path` as JSON, `Null` while the server isn't up yet.
async fn http_try(addr: SocketAddr, path: &str) -> Value {
    match tokio::net::TcpStream::connect(addr).await {
        Ok(_) => serde_json::from_str(&http_text(addr, path).await.split_once("\r\n\r\n").map(|(_, b)| b.to_owned()).unwrap_or_default()).unwrap_or(Value::Null),
        Err(_) => Value::Null,
    }
}

/// GET `path`: the whole response, headers and body.
async fn http_text(addr: SocketAddr, path: &str) -> String {
    let Ok(mut stream) = tokio::net::TcpStream::connect(addr).await else { return String::new() };
    let request = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    let _ = timeout(T, stream.read_to_string(&mut response)).await;
    response
}

#[tokio::test(flavor = "multi_thread")]
async fn apps_publish_a_stream_that_a_relay_copies_to_subscribers() {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let listen = format!("/ip4/127.0.0.1/tcp/{port}");
    let relay = NodeProc::start_with("replicate-relay", &["--listen", &listen, "--is-relay", "true"]);
    let (publisher, listener) = (NodeProc::start("replicate-pub"), NodeProc::start("replicate-sub"));
    let mut wr = Client::new(relay.ws, "").await;
    let relay_id = wr.request(json!({ "op": "hello", "version": 1 })).await["peerId"].as_str().unwrap().to_owned();
    let (mut wp, mut ws) = (Client::new(publisher.ws, "").await, Client::new(listener.ws, "").await);
    wp.request(json!({ "op": "hello", "version": 1 })).await;
    let listener_id = ws.request(json!({ "op": "hello", "version": 1 })).await["peerId"].clone();

    let published = wp.request(json!({ "op": "publish", "via": [format!("{listen}/p2p/{relay_id}")] })).await;
    let (ch_p, ticket) = (published["ch"].as_u64().unwrap(), published["ticket"].clone());
    assert!(ticket.as_str().unwrap().starts_with("rts1."));
    assert_eq!(wp.event("credit", Some(ch_p)).await["messages"], 16);
    let bad = ws.try_request(json!({ "op": "subscribe", "ticket": "rts1.nope" })).await;
    assert_eq!(bad["err"]["code"], "bad_ticket");
    let ch_s = ws.request(json!({ "op": "subscribe", "ticket": ticket })).await["ch"].as_u64().unwrap();
    assert_eq!(wp.event("subscribed", Some(ch_p)).await["peer"], listener_id, "the relay says who subscribed");

    for i in 0..5u8 {
        wp.send(ch_p, &[i; 100]).await;
    }
    for i in 0..5u8 {
        assert_eq!(ws.data(ch_s).await, vec![i; 100]);
    }
    // The relay's /admin/flow shows the stream, its subscriber, and queues within their limits.
    let (_, flow) = http(relay.ws, "GET", "/admin/flow", None).await;
    let replicate = &flow["replicate"];
    assert_eq!((&replicate["max_queued"], &replicate["queue_frames"]), (&json!(64 * 1024 * 1024), &json!(32)), "{flow}");
    let stream = &replicate["streams"][0];
    assert_eq!((&stream["phase"], &stream["subscribers"][0]["peer"]), (&json!("live"), &listener_id), "{flow}");
    assert!(stream["subscribers"][0]["frames"].as_u64().unwrap() <= 32);
    wp.request(json!({ "op": "close", "ch": ch_p })).await;
    assert_eq!(wp.event("closed", Some(ch_p)).await["error"], Value::Null);
    ws.event("eof", Some(ch_s)).await;
    assert_eq!(ws.event("closed", Some(ch_s)).await["error"], Value::Null);
}

#[tokio::test(flavor = "multi_thread")]
async fn apps_flood_topics_sign_and_v3_keeps_them_to_their_prefixes() {
    let (a, b) = (NodeProc::start("topic-a"), NodeProc::start("topic-b"));
    let (mut wa, mut wb) = (Client::new(a.ws, "").await, Client::new(b.ws, "").await);
    wa.request(json!({ "op": "hello", "version": 1 })).await;
    let b_hello = wb.request(json!({ "op": "hello", "version": 1 })).await;
    // A channel connects the nodes; gossipsub runs over that connection.
    wb.request(json!({ "op": "register", "protocol": ECHO })).await;
    wa.request(json!({ "op": "open", "peer": b_hello["peerId"], "protocol": ECHO, "hint": b_hello["hint"] })).await;
    wb.request(json!({ "op": "topic_subscribe", "topic": "/test/search/1" })).await;
    wa.request(json!({ "op": "topic_subscribe", "topic": "/test/search/1" })).await;

    let heard = timeout(T, async {
        loop {
            wa.request(json!({ "op": "topic_publish", "topic": "/test/search/1", "data": data_encoding::BASE64.encode(b"hi") })).await;
            let wait = timeout(Duration::from_millis(500), wb.event("topic", None));
            if let Ok(ev) = wait.await {
                break ev;
            }
        }
    })
    .await
    .expect("B never heard A");
    assert_eq!(heard["topic"], "/test/search/1");
    assert_eq!(data_encoding::BASE64.decode(heard["data"].as_str().unwrap().as_bytes()).unwrap(), b"hi");
    let bad = wa.try_request(json!({ "op": "topic_publish", "topic": "nope", "data": "" })).await;
    assert_eq!(bad["err"]["code"], "bad_request");
    wb.request(json!({ "op": "topic_unsubscribe", "topic": "/test/search/1" })).await;
    assert_eq!(wb.try_request(json!({ "op": "topic_unsubscribe", "topic": "/test/search/1" })).await["err"]["code"], "not_subscribed");

    // v3: topics outside the grant's prefixes are forbidden.
    let mut app = v3_client(a.ws, Some(APP_ORIGIN)).await;
    let hello = json!({ "op": "hello", "version": 3, "regular": { "tor": false }, "app": "Topics",
                        "scopes": { "protocols": ["/test/"], "status": false, "topics": ["/test/"] } });
    let challenge = app.request(hello).await["challenge"].clone();
    let (_, _, page) = browser(a.ws, "GET", &challenge["ui"].as_str().unwrap().split_once(&a.ws.to_string()).unwrap().1.to_owned(), None).await;
    assert!(page.contains("messages on topics <code>/test/</code>"), "{page}");
    decide(a.ws, &challenge["ui"], "approve").await;
    assert_eq!(app.event("auth", None).await["granted"], true);
    app.request(json!({ "op": "topic_subscribe", "topic": "/test/x/1" })).await;
    assert_eq!(app.try_request(json!({ "op": "topic_subscribe", "topic": "/other/1" })).await["err"]["code"], "forbidden");
    assert_eq!(app.try_request(json!({ "op": "topic_publish", "topic": "/other/1", "data": "" })).await["err"]["code"], "forbidden");
    assert_eq!(app.try_request(json!({ "op": "sign", "domain": "/test/x", "data": "" })).await["err"]["code"], "forbidden", "no sign scope");

    // Signatures: by the node's key, checkable by anyone against its id, for their domain only.
    let data = data_encoding::BASE64.encode(b"entry");
    let signed = wa.request(json!({ "op": "sign", "domain": "/test/dir/1", "data": data })).await;
    let peer = signed["peerId"].clone();
    let check = |domain: &str| json!({ "op": "verify", "peer": peer, "domain": domain, "data": data, "signature": signed["signature"] });
    assert_eq!(wb.request(check("/test/dir/1")).await["valid"], true);
    assert_eq!(wb.request(check("/test/other/1")).await["valid"], false);
    assert_eq!(wa.try_request(json!({ "op": "sign", "domain": "nope", "data": data })).await["err"]["code"], "bad_request");
    let mut signer = v3_client(a.ws, Some(APP_ORIGIN)).await;
    let hello = json!({ "op": "hello", "version": 3, "regular": { "tor": false }, "app": "Signer",
                        "scopes": { "protocols": [], "status": false, "sign": ["/test/"] } });
    let challenge = signer.request(hello).await["challenge"].clone();
    decide(a.ws, &challenge["ui"], "approve").await;
    assert_eq!(signer.event("auth", None).await["granted"], true);
    signer.request(json!({ "op": "sign", "domain": "/test/dir/1", "data": data })).await;
    assert_eq!(signer.try_request(json!({ "op": "sign", "domain": "/other/1", "data": data })).await["err"]["code"], "forbidden");
}
