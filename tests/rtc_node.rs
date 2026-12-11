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
        let ws = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        let dir = std::env::temp_dir().join(format!("rtc-node-test-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let child = std::process::Command::new(env!("CARGO_BIN_EXE_rtc-node"))
            .args(["--state-dir", dir.to_str().unwrap(), "--ws-listen", &ws.to_string()])
            .args(["--listen", "/ip4/127.0.0.1/tcp/0", "--dns", "false", "--auto-relay", "false"])
            .args(["--upnp", "false", "--mdns", "false", "--mesh-peers", "0"])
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

#[tokio::test(flavor = "multi_thread")]
async fn v2_accepts_pages_served_from_loopback() {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let a = NodeProc::start("origins");
    Client::new(a.ws, "/v2").await; // up
    let with_origin = |path: &str, origin: &str| {
        let mut request = format!("ws://{}{path}", a.ws).into_client_request().unwrap();
        request.headers_mut().insert("origin", origin.parse().unwrap());
        tokio_tungstenite::connect_async(request)
    };
    assert!(with_origin("/v2", "http://localhost:5173").await.is_ok());
    assert!(with_origin("/v2", "http://[::1]:8080").await.is_ok());
    assert!(with_origin("/v2", "http://evil.example").await.is_err());
    assert!(with_origin("/v1", "http://localhost:5173").await.is_err(), "v1 keeps its --allow-origin list");
}
