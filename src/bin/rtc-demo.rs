//! Demo and test driver for libp2p-rtc, with a minimal signalling server.
//!
//!   rtc-demo signal --listen 0.0.0.0:7000
//!   rtc-demo relay  --signal HOST:7000 --port 4001 --external 1.2.3.4 [--max-circuit-bytes N]
//!   rtc-demo serve  --signal HOST:7000 --name bob [--relay]
//!   rtc-demo send   --signal HOST:7000 --to bob --bytes N [--expect direct|relayed|tor|fail]
//!
//! With `--features tor`, `serve` and `send` also take `--onion-dir DIR` (host an onion service
//! and dial onion addresses as a last resort), `--onion-only` (privacy mode: Tor only) and
//! `--tor-config FILE` (extra Arti config, e.g. a private test network).
//!
//! Signalling is a line protocol over TCP: `PUT <name> <value>...` → `OK`, `GET <name>` → the
//! values (empty line if unknown). It stands in for spore's Freenet directory contract.

use std::collections::HashMap;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use libp2p::multiaddr::Protocol;
use libp2p_rtc::{Config, Event, Keypair, Multiaddr, Node, PeerId, RelayLimits};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{timeout, Instant};

type Fail = Box<dyn std::error::Error>;

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some((command, rest)) = args.split_first() else {
        eprintln!("usage: rtc-demo signal|relay|serve|send [--flag value]...");
        return ExitCode::from(2);
    };
    let flags = parse_flags(rest);
    let result = match command.as_str() {
        "signal" => signal_server(&flags).await,
        "relay" => relay(&flags).await,
        "serve" => serve(&flags).await,
        "send" => send(&flags).await,
        other => Err(format!("unknown command {other}").into()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("rtc-demo: {e}");
            ExitCode::FAILURE
        }
    }
}

/// `--key value` pairs; a flag followed by another flag (or nothing) is a boolean "true".
fn parse_flags(args: &[String]) -> HashMap<String, String> {
    let mut flags = HashMap::new();
    let mut i = 0;
    while i < args.len() {
        let key = args[i].trim_start_matches("--").to_owned();
        match args.get(i + 1).filter(|v| !v.starts_with("--")) {
            Some(value) => {
                flags.insert(key, value.clone());
                i += 2;
            }
            None => {
                flags.insert(key, "true".into());
                i += 1;
            }
        }
    }
    flags
}

fn flag<'a>(flags: &'a HashMap<String, String>, key: &str) -> Result<&'a str, Fail> {
    flags.get(key).map(String::as_str).ok_or_else(|| format!("missing --{key}").into())
}

async fn signal_server(flags: &HashMap<String, String>) -> Result<(), Fail> {
    let listener = TcpListener::bind(flag(flags, "listen")?).await?;
    let table: Arc<Mutex<HashMap<String, String>>> = Default::default();
    println!("signal: listening on {}", listener.local_addr()?);
    loop {
        let (socket, _) = listener.accept().await?;
        let table = table.clone();
        tokio::spawn(async move {
            let (read, mut write) = socket.into_split();
            let mut lines = BufReader::new(read).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let mut words = line.splitn(3, ' ');
                let reply = match (words.next(), words.next()) {
                    (Some("PUT"), Some(name)) => {
                        let value = words.next().unwrap_or_default().to_owned();
                        println!("signal: PUT {name} {value}");
                        table.lock().unwrap().insert(name.to_owned(), value);
                        "OK".to_owned()
                    }
                    (Some("GET"), Some(name)) => table.lock().unwrap().get(name).cloned().unwrap_or_default(),
                    _ => "ERR".to_owned(),
                };
                if write.write_all(format!("{reply}\n").as_bytes()).await.is_err() {
                    break;
                }
            }
        });
    }
}

async fn signal_request(server: &str, line: &str) -> Result<String, Fail> {
    let mut socket = TcpStream::connect(server).await?;
    socket.write_all(format!("{line}\n").as_bytes()).await?;
    let mut reply = String::new();
    BufReader::new(socket).read_line(&mut reply).await?;
    Ok(reply.trim_end().to_owned())
}

async fn signal_put(server: &str, name: &str, addrs: &[Multiaddr]) -> Result<(), Fail> {
    let values: Vec<String> = addrs.iter().map(ToString::to_string).collect();
    match signal_request(server, &format!("PUT {name} {}", values.join(" "))).await?.as_str() {
        "OK" => Ok(()),
        other => Err(format!("signal server answered {other:?}").into()),
    }
}

/// Waits until `name` has been published, polling the signal server.
async fn signal_get(server: &str, name: &str) -> Result<Vec<Multiaddr>, Fail> {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let reply = signal_request(server, &format!("GET {name}")).await?;
        if !reply.is_empty() {
            return reply.split(' ').map(|a| a.parse().map_err(Into::into)).collect();
        }
        if Instant::now() > deadline {
            return Err(format!("{name} was never published").into());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn peer_of(addr: &Multiaddr) -> Result<PeerId, Fail> {
    match addr.iter().last() {
        Some(Protocol::P2p(peer)) => Ok(peer),
        _ => Err(format!("{addr} doesn't end in /p2p/<peer id>").into()),
    }
}

fn log_events(mut events: tokio::sync::mpsc::UnboundedReceiver<Event>, who: &'static str) {
    tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            println!("{who}: {event:?}");
        }
    });
}

/// Clearnet by default; `--onion-dir` adds Tor, `--onion-only` uses nothing but Tor.
fn node_config(flags: &HashMap<String, String>, name: &str) -> Result<Config, Fail> {
    let keypair = Keypair::generate_ed25519();
    match flags.get("onion-dir") {
        None if flags.contains_key("onion-only") => Err("--onion-only needs --onion-dir".into()),
        None => Ok(Config::new(keypair)),
        #[cfg(feature = "tor")]
        Some(dir) => {
            let dir = std::path::PathBuf::from(dir);
            let onion = libp2p_rtc::OnionConfig {
                state_dir: dir.join("state"),
                cache_dir: dir.join("cache"),
                nickname: name.to_owned(),
                port: 4001,
                // e.g. a private test network's authorities (see nix/vm-test.nix)
                config_file: flags.get("tor-config").map(std::path::PathBuf::from),
            };
            if flags.contains_key("onion-only") {
                Ok(Config::onion_only(keypair, onion))
            } else {
                let mut config = Config::new(keypair);
                config.onion = Some(onion);
                Ok(config)
            }
        }
        #[cfg(not(feature = "tor"))]
        Some(_) => {
            let _ = name;
            Err("built without Tor support; rebuild with --features tor".into())
        }
    }
}

async fn relay(flags: &HashMap<String, String>) -> Result<(), Fail> {
    let signal = flag(flags, "signal")?;
    let port: u16 = flag(flags, "port")?.parse()?;
    let external = flag(flags, "external")?;
    let mut limits = RelayLimits::default();
    if let Some(bytes) = flags.get("max-circuit-bytes") {
        limits.max_circuit_bytes = bytes.parse()?;
    }
    let mut config = Config::new(Keypair::generate_ed25519());
    config.listen = vec![format!("/ip4/0.0.0.0/udp/{port}/quic-v1").parse()?, format!("/ip4/0.0.0.0/tcp/{port}").parse()?];
    let quic: Multiaddr = format!("/ip4/{external}/udp/{port}/quic-v1").parse()?;
    config.external_addrs = vec![quic.clone(), format!("/ip4/{external}/tcp/{port}").parse()?];
    config.relay = Some(limits.clone());
    let (node, events, _incoming) = Node::start(config).await?;
    log_events(events, "relay");
    // QUIC: dialling out from the listening UDP socket keeps NAT mappings that DCUtR can reuse.
    signal_put(signal, "relay", &[quic.with(Protocol::P2p(node.peer_id()))]).await?;
    println!("relay: {} up, max {} bytes per circuit", node.peer_id(), limits.max_circuit_bytes);
    std::future::pending().await
}

async fn serve(flags: &HashMap<String, String>) -> Result<(), Fail> {
    let signal = flag(flags, "signal")?;
    let name = flag(flags, "name")?;
    let (node, events, mut incoming) = Node::start(node_config(flags, name)?).await?;
    log_events(events, "serve");
    let mut addrs = node.listen_addrs().await?;
    if flags.contains_key("relay") {
        let relay = signal_get(signal, "relay").await?.remove(0);
        addrs.push(timeout(Duration::from_secs(30), node.reserve(relay)).await??);
    }
    signal_put(signal, name, &addrs).await?;
    println!("serve: {} published as {name}: {addrs:?}", node.peer_id());
    // Echo every message on every channel.
    while let Some(mut channel) = incoming.next().await {
        tokio::spawn(async move {
            println!("serve: channel {:?} from {}", channel.label(), channel.peer());
            while let Ok(Some(message)) = channel.recv().await {
                if channel.send(&message).await.is_err() {
                    break;
                }
            }
            println!("serve: channel {:?} closed", channel.label());
        });
    }
    Ok(())
}

async fn send(flags: &HashMap<String, String>) -> Result<(), Fail> {
    let signal = flag(flags, "signal")?;
    let to = flag(flags, "to")?;
    let bytes: usize = flag(flags, "bytes")?.parse()?;
    let expect = flags.get("expect").map(String::as_str);
    let (node, mut events, _incoming) = Node::start(node_config(flags, "sender")?).await?;

    let addrs = signal_get(signal, to).await?;
    let peer = peer_of(addrs.last().ok_or("no addresses published")?)?;
    println!("send: dialling {peer} at {addrs:?}");
    timeout(Duration::from_secs(60), node.dial(peer, addrs)).await??;

    // Settle the path before opening the channel: hole punching closes the relayed connection,
    // which would take a channel opened on it down too. Only the side that received the relayed
    // connection drives DCUtR and learns of failure; as the dialler we only hear of success, so
    // silence for 20 s (DCUtR gives up after three attempts, ~12 s) means we stay relayed.
    let mut direct = None;
    let mut over_tor = false;
    let deadline = Instant::now() + Duration::from_secs(20);
    while direct.is_none() {
        let event = match timeout(deadline.saturating_duration_since(Instant::now()), events.recv()).await {
            Ok(Some(event)) => event,
            Ok(None) => return Err("node shut down".into()),
            Err(_) => {
                println!("send: no hole-punch result within 20 s, staying relayed");
                direct = Some(false);
                break;
            }
        };
        println!("send: {event:?}");
        match event {
            Event::Connected { peer: p, relayed: false, addr } if p == peer => {
                over_tor = addr.iter().any(|p| matches!(p, Protocol::Onion3(_)));
                direct = Some(true);
            }
            Event::HolePunched { peer: p } if p == peer => direct = Some(true),
            Event::HolePunchFailed { peer: p, .. } if p == peer => direct = Some(false),
            _ => {}
        }
    }
    let path = match direct {
        _ if over_tor => "tor",
        Some(true) => "direct",
        _ => "relayed",
    };
    println!("send: path {path}");

    let transfer = echo(&node, peer, bytes).await;
    println!("send: transfer of {bytes} bytes: {transfer:?}");
    match (expect, transfer) {
        (Some("fail"), Err(_)) => Ok(()),
        (Some("fail"), Ok(())) => Err("transfer succeeded but was expected to fail".into()),
        (_, Err(e)) => Err(e),
        (Some(want), Ok(())) if want != path => Err(format!("path was {path}, expected {want}").into()),
        (_, Ok(())) => Ok(()),
    }
}

/// Sends `bytes` in 64 KiB messages and checks each comes back unchanged.
async fn echo(node: &Node, peer: PeerId, bytes: usize) -> Result<(), Fail> {
    let mut channel = node.open_channel(peer, "echo").await?;
    let mut sent = 0;
    while sent < bytes {
        let chunk: Vec<u8> = (sent..(sent + 64 * 1024).min(bytes)).map(|i| (i % 251) as u8).collect();
        channel.send(&chunk).await?;
        let back = timeout(Duration::from_secs(30), channel.recv()).await?.map_err(|e| e.to_string())?;
        if back.as_deref() != Some(&chunk[..]) {
            return Err(format!("echo mismatch after {sent} bytes").into());
        }
        sent += chunk.len();
    }
    channel.close().await?;
    Ok(())
}
