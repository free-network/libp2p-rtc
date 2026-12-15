//! Every option is a CLI flag and a key in the JSON config file; a flag overrides the file.
//! One struct is both, so the two can't drift apart: clap parses it from the command line, serde
//! from the file, and merging overlays the flags' JSON on the file's.

use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::Parser;
use libp2p_rtc::metering::Terms;
use libp2p_rtc::{AutoRelay, Config, Keypair, Multiaddr, RelayLimits, BOOTSTRAP_RELAYS};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::Fail;

/// A standalone libp2p-rtc node that apps drive over a WebSocket (see PROTOCOL.md). With
/// `--is-relay` it also relays for other peers.
#[derive(Parser, Serialize, Deserialize, Debug, Clone, Default, PartialEq)]
#[command(name = "rtc-node", version = crate::report::version())]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct Settings {
    #[command(subcommand)]
    #[serde(skip)]
    pub command: Option<Command>,
    /// Config file (JSON, keys as the flags' names) [default: <state-dir>/config.json].
    #[arg(long)]
    #[serde(skip)]
    pub config: Option<PathBuf>,
    /// Identity, ledger and relay list [default: the platform's data dir/rtc-node].
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state_dir: Option<PathBuf>,

    /// WebSocket and admin address [default: 127.0.0.1:7700].
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ws_listen: Option<SocketAddr>,
    /// Clients must send `Authorization: Bearer <token>` or `?token=<token>`.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    /// Required for /admin. Without it, /admin only answers connections from loopback.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub admin_token: Option<String>,
    /// Browser origins allowed to connect (repeatable). Requests without an Origin always are.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allow_origin: Option<Vec<String>>,

    /// libp2p port for QUIC and TCP, IPv4 and IPv6 [default: 0, any free port].
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    /// libp2p listen addresses (repeatable); replaces the ones `--port` makes.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub listen: Option<Vec<Multiaddr>>,
    /// Public IP the node is reachable on (repeatable); needs a fixed `--port`.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub external_ip: Option<Vec<IpAddr>>,
    /// Publicly reachable multiaddrs (repeatable), next to those from `--external-ip`.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub external_addr: Option<Vec<Multiaddr>>,
    /// Resolve /dns addresses [default: true].
    #[arg(long, num_args = 0..=1, default_missing_value = "true")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dns: Option<bool>,
    /// Name server to resolve /dns addresses with instead of the system's (repeatable); for
    /// systems without /etc/resolv.conf, such as Android.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dns_server: Option<Vec<IpAddr>>,
    /// Upgrade relayed connections to direct ones (DCUtR) [default: true].
    #[arg(long, num_args = 0..=1, default_missing_value = "true")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hole_punching: Option<bool>,
    /// Close connections idle for this long [default: 60].
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idle_timeout_secs: Option<u64>,

    /// Ask the router to forward a port to us (UPnP), so peers can reach us directly [default: true].
    #[arg(long, num_args = 0..=1, default_missing_value = "true")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upnp: Option<bool>,
    /// Find and connect to peers on the local network (mDNS) [default: true].
    #[arg(long, num_args = 0..=1, default_missing_value = "true")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mdns: Option<bool>,

    /// Peers to stay directly connected to, relays included, so the network holds together
    /// without them; 0 connects only when asked [default: 6].
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mesh_peers: Option<usize>,

    /// Pick relays and reserve on them while not publicly reachable [default: true].
    #[arg(long, num_args = 0..=1, default_missing_value = "true")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_relay: Option<bool>,
    /// Reservations to hold while not publicly reachable [default: 2].
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reservations: Option<usize>,
    /// Relays to start from (repeatable) [default: the built-in list].
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bootstrap: Option<Vec<Multiaddr>>,

    /// Replace this binary with the nightly release hourly when it differs, then restart
    /// [default: true]. Only release builds do.
    #[arg(long, num_args = 0..=1, default_missing_value = "true")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auto_update: Option<bool>,

    /// Report crashes and errors to the project's Sentry [default: true in release builds; never
    /// in onion-only mode, which must not reveal our IP]. `SENTRY_DSN` sends them elsewhere, and
    /// turns them on in builds from source. Read at startup.
    #[arg(long, num_args = 0..=1, default_missing_value = "true")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub crash_reports: Option<bool>,

    /// Every 15 minutes, probe two random peers: connect time, path, round trips (the "Lag"
    /// view in the admin UI) [default: true; never in onion-only mode].
    #[arg(long, num_args = 0..=1, default_missing_value = "true")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub probe: Option<bool>,
    /// Send the probes' results to the lag collector hourly, anonymously and over Tor: no peer
    /// ids, no addresses, times by the hour (PROTOCOL.md, "Lag reports") [default: true].
    #[arg(long, num_args = 0..=1, default_missing_value = "true")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub report: Option<bool>,
    /// The lag collector's onion address (`….onion`) [default: the public collector]. A
    /// `host:port` is reached without Tor, revealing our IP: for tests and private setups.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub collector: Option<String>,
    /// Tests: seconds between probe rounds [default: 900].
    #[arg(long, hide = true)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub probe_interval_secs: Option<u64>,
    /// Tests: send a report once its probes are this old, not only once their hour is over.
    #[arg(long, hide = true)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub report_interval_secs: Option<u64>,
    /// Tests: the proof-of-work difficulty to seal reports with until the collector names one.
    #[arg(long, hide = true)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub report_difficulty: Option<u8>,

    /// Once publicly reachable, get a certificate for our IP's name from a nodetrust issuer and
    /// serve secure websockets with it, so browsers can dial us [default: true; never in
    /// onion-only mode].
    #[arg(long, num_args = 0..=1, default_missing_value = "true")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nodetrust: Option<bool>,

    /// The nodetrust issue server [default: the public one, zone nt.libp2p-nodetrust.dev].
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nodetrust_issuer: Option<Multiaddr>,

    /// Where to serve secure websockets with the nodetrust certificate (repeatable)
    /// [default: /ip4/0.0.0.0/tcp/4443/tls/ws and /ip6/::/tcp/4443/tls/ws].
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wss_listen: Option<Vec<Multiaddr>>,

    /// Relay for other peers, metered: true always, false never [default: while a public IP
    /// address of ours is confirmed].
    #[arg(long, num_args = 0..=1, default_missing_value = "true")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_relay: Option<bool>,
    /// Key of the operator family this relay belongs to, shared by all of its relays: created if
    /// missing, then copy it to the others. They announce it, signed, and nodes don't use two of
    /// them together [default: <state-dir>/family.key if it exists].
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub relay_family_key: Option<PathBuf>,
    /// Bytes one relayed circuit may carry.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_circuit_bytes: Option<u64>,
    /// Seconds one relayed circuit may stay open.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_circuit_secs: Option<u64>,
    /// Circuits relayed at once.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_circuits: Option<usize>,
    /// Circuits one peer may have open through us.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_circuits_per_peer: Option<usize>,
    /// Peers that may hold a reservation on us.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_reservations: Option<usize>,
    /// Bytes every peer may have relayed before it has to repay.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub free_allowance: Option<u64>,
    /// Proof-of-work exchange rate: credit per expected SHA-256 hash.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pow_bytes_per_hash: Option<u64>,
    /// Most credit one proof-of-work challenge buys.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_pow_bytes: Option<u64>,
    /// Replicate live streams for peers: one upload in, a copy to each subscriber, metered like
    /// circuits [default: true].
    #[arg(long, num_args = 0..=1, default_missing_value = "true")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replicate: Option<bool>,
    /// Bytes per second all replicated streams may send to subscribers together [default: unlimited].
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replicate_rate: Option<u64>,
    /// Pipe connections to onion addresses over Tor for peers without Tor (browsers), metered
    /// like circuits [default: true].
    #[arg(long, num_args = 0..=1, default_missing_value = "true")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub onion_relay: Option<bool>,

    /// Ignored: Tor is always on. Kept so existing configs and command lines still work.
    #[arg(long, num_args = 0..=1, default_missing_value = "true", hide = true)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tor: Option<bool>,
    /// Tor only: no clearnet transports, DNS, relaying or hole punching [default: false].
    #[arg(long, num_args = 0..=1, default_missing_value = "true")]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub onion_only: Option<bool>,
    /// Port of the onion service [default: 4001].
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub onion_port: Option<u16>,
    /// Extra Arti config file, e.g. a private test network's authorities.
    #[arg(long)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tor_config: Option<PathBuf>,
}

#[derive(clap::Subcommand, Debug, Clone, PartialEq)]
pub enum Command {
    /// Replace this binary with the nightly release if it differs, and exit.
    Update,
}

/// As JSON with only the keys that are set.
pub fn to_object(settings: &Settings) -> Map<String, Value> {
    match serde_json::to_value(settings).expect("settings serialize") {
        Value::Object(map) => map,
        _ => unreachable!("settings are a struct"),
    }
}

pub fn from_object(map: Map<String, Value>) -> Result<Settings, Fail> {
    Ok(serde_json::from_value(Value::Object(map))?)
}

/// `file` with every key set in `cli` overwritten.
pub fn merge(file: &Settings, cli: &Settings) -> Settings {
    let mut merged = to_object(file);
    merged.extend(to_object(cli));
    let mut settings = from_object(merged).expect("merging valid settings stays valid");
    settings.config = cli.config.clone();
    settings
}

/// Keys the CLI sets, which edits to the config file don't affect.
pub fn overridden(cli: &Settings) -> Vec<String> {
    to_object(cli).into_iter().map(|(k, _)| k).collect()
}

pub fn state_dir(cli: &Settings) -> PathBuf {
    cli.state_dir.clone().unwrap_or_else(|| {
        dirs::data_dir().unwrap_or_else(|| PathBuf::from(".")).join("rtc-node")
    })
}

/// The config file: `--config`, or `config.json` in the state dir given on the command line.
/// The effective settings, or the flags alone when the config file doesn't load (`run` reports
/// that error): for what's decided before the node starts.
pub fn effective_or_flags(cli: &Settings) -> Settings {
    load_file(&config_path(cli)).map(|file| merge(&file, cli)).unwrap_or_else(|_| cli.clone())
}

pub fn config_path(cli: &Settings) -> PathBuf {
    cli.config.clone().unwrap_or_else(|| state_dir(cli).join("config.json"))
}

/// The config file's settings; none if it doesn't exist yet.
pub fn load_file(path: &Path) -> Result<Settings, Fail> {
    match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(|e| format!("{}: {e}", path.display()).into()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Settings::default()),
        Err(e) => Err(format!("{}: {e}", path.display()).into()),
    }
}

/// Writes to a temporary file and renames it, so a crash never leaves half a file.
pub fn write_atomically(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, bytes)?;
    std::fs::rename(tmp, path)
}

impl Settings {
    pub fn ws_listen(&self) -> SocketAddr {
        self.ws_listen.unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 7700)))
    }

    /// Relay limits from the flags, defaults for the rest.
    pub fn relay_limits(&self) -> RelayLimits {
        let d = RelayLimits::default();
        let t = Terms::default();
        RelayLimits {
            max_circuit_bytes: self.max_circuit_bytes.unwrap_or(d.max_circuit_bytes),
            max_circuit_duration: self.max_circuit_secs.map_or(d.max_circuit_duration, Duration::from_secs),
            max_circuits: self.max_circuits.unwrap_or(d.max_circuits),
            max_circuits_per_peer: self.max_circuits_per_peer.unwrap_or(d.max_circuits_per_peer),
            max_reservations: self.max_reservations.unwrap_or(d.max_reservations),
            terms: Terms {
                free_allowance: self.free_allowance.unwrap_or(t.free_allowance),
                pow_bytes_per_hash: self.pow_bytes_per_hash.unwrap_or(t.pow_bytes_per_hash),
                max_pow_bytes: self.max_pow_bytes.unwrap_or(t.max_pow_bytes),
                ..t
            },
            replicate: self.replicate.unwrap_or(true).then(|| libp2p_rtc::ReplicateLimits { rate: self.replicate_rate, ..Default::default() }),
            onion: self.onion_relay.unwrap_or(true).then(libp2p_rtc::OnionRelayLimits::default),
        }
    }

    /// Addresses peers can dial us on without a relay, from `--external-ip` and `--external-addr`.
    pub fn external_addrs(&self) -> Result<Vec<Multiaddr>, Fail> {
        let mut addrs = self.external_addr.clone().unwrap_or_default();
        let ips = self.external_ip.clone().unwrap_or_default();
        let port = self.port.unwrap_or(0);
        if !ips.is_empty() && port == 0 {
            return Err("--external-ip needs a fixed --port".into());
        }
        for ip in ips {
            let ip = match ip {
                IpAddr::V4(ip) => format!("/ip4/{ip}"),
                IpAddr::V6(ip) => format!("/ip6/{ip}"),
            };
            addrs.push(format!("{ip}/udp/{port}/quic-v1").parse()?);
            addrs.push(format!("{ip}/tcp/{port}").parse()?);
        }
        Ok(addrs)
    }

    /// The library config, minus the state (keypair, ledger, relay book) the caller loads.
    pub fn node_config(&self, keypair: Keypair) -> Result<Config, Fail> {
        let mut config = Config::new(keypair);
        let port = self.port.unwrap_or(0);
        config.listen = match &self.listen {
            Some(listen) => listen.clone(),
            None => [
                format!("/ip4/0.0.0.0/udp/{port}/quic-v1"),
                format!("/ip4/0.0.0.0/tcp/{port}"),
                format!("/ip6/::/udp/{port}/quic-v1"),
                format!("/ip6/::/tcp/{port}"),
            ]
            .iter()
            .map(|a| a.parse())
            .collect::<Result<_, _>>()?,
        };
        config.external_addrs = self.external_addrs()?;
        config.dns = self.dns.unwrap_or(true);
        config.dns_servers = self.dns_server.clone().unwrap_or_default();
        config.hole_punching = self.hole_punching.unwrap_or(true);
        if let Some(secs) = self.idle_timeout_secs {
            config.idle_timeout = Duration::from_secs(secs);
        }
        config.relay = (self.is_relay != Some(false)).then(|| self.relay_limits());
        config.relay_only_when_reachable = self.is_relay.is_none();
        config.upnp = self.upnp.unwrap_or(true);
        config.mdns = self.mdns.unwrap_or(true);
        if let Some(n) = self.mesh_peers {
            config.mesh_peers = n;
        }
        if self.auto_relay.unwrap_or(true) {
            config.auto_relay = Some(AutoRelay {
                bootstrap: match &self.bootstrap {
                    Some(bootstrap) => bootstrap.clone(),
                    None => BOOTSTRAP_RELAYS.iter().map(|a| a.parse()).collect::<Result<_, _>>()?,
                },
                reservations: self.reservations.unwrap_or(2),
                ..AutoRelay::default()
            });
        }
        if self.nodetrust.unwrap_or(true) {
            let mut nodetrust = libp2p_rtc::Nodetrust::new(state_dir(self).join("nodetrust"));
            if let Some(issuer) = &self.nodetrust_issuer {
                nodetrust.issuer = issuer.clone();
            }
            if let Some(listen) = &self.wss_listen {
                nodetrust.listen = listen.clone();
            }
            config.nodetrust = Some(nodetrust);
        }
        if self.tor.is_some() {
            tracing::warn!("the tor option is ignored: Tor is always on");
        }
        let mut onion = libp2p_rtc::OnionConfig::in_dir(state_dir(self).join("tor"));
        onion.nickname = "rtc-node".into();
        onion.port = self.onion_port.unwrap_or(4001);
        onion.config_file = self.tor_config.clone();
        if self.onion_only.unwrap_or(false) {
            // A fresh config: relays are clearnet, and nodetrust certificates name our IP.
            config = Config::onion_only(config.keypair, onion);
        } else {
            config.onion = onion;
        }
        Ok(config)
    }
}

/// Every option for the admin UI's form, from the clap definitions: `key` (as in the config file),
/// `help`, and `kind`: `bool`, `number`, `string`, or `list` (of strings).
pub fn options() -> Vec<serde_json::Value> {
    use clap::CommandFactory;
    use std::any::TypeId;
    Settings::command()
        .get_arguments()
        .filter_map(|arg| {
            let key = arg.get_long()?;
            if key == "config" || arg.is_hide_set() {
                return None; // where the file is can't live in the file; hidden ones are obsolete
            }
            let parser = arg.get_value_parser().type_id();
            let number = [TypeId::of::<u16>(), TypeId::of::<u64>(), TypeId::of::<usize>()].iter().any(|t| parser == *t);
            let kind = if matches!(arg.get_action(), clap::ArgAction::Append) {
                "list"
            } else if parser == TypeId::of::<bool>() {
                "bool"
            } else if number {
                "number"
            } else {
                "string"
            };
            let help = arg.get_help().map(ToString::to_string).unwrap_or_default();
            Some(serde_json::json!({ "key": key, "help": help, "kind": kind }))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flags_override_the_file_and_round_trip() {
        let file: Settings = serde_json::from_str(r#"{"is-relay": true, "max-circuits": 3, "port": 4001}"#).unwrap();
        let cli = Settings::try_parse_from(["rtc-node", "--is-relay", "false", "--max-circuits-per-peer", "2"]).unwrap();
        let merged = merge(&file, &cli);
        assert_eq!(merged.is_relay, Some(false));
        assert_eq!(merged.max_circuits, Some(3));
        assert_eq!(merged.max_circuits_per_peer, Some(2));
        assert_eq!(merged.port, Some(4001));
        assert_eq!(overridden(&cli), vec!["is-relay", "max-circuits-per-peer"]);
        assert_eq!(from_object(to_object(&merged)).unwrap(), Settings { config: None, ..merged });

        let bare = Settings::try_parse_from(["rtc-node", "--is-relay"]).unwrap();
        assert_eq!(bare.is_relay, Some(true));
        assert!(serde_json::from_str::<Settings>(r#"{"no-such-option": 1}"#).is_err());
    }

    #[test]
    fn options_describe_every_config_key_with_its_type() {
        let options = options();
        let kind = |key: &str| options.iter().find(|o| o["key"] == key).map(|o| o["kind"].as_str().unwrap().to_owned());
        assert_eq!(kind("is-relay").as_deref(), Some("bool"));
        assert_eq!(kind("port").as_deref(), Some("number"));
        assert_eq!(kind("bootstrap").as_deref(), Some("list"));
        assert_eq!(kind("token").as_deref(), Some("string"));
        assert_eq!(kind("config"), None);
        // Every option the form offers is a key the config file accepts, and the other way round.
        let keys: Vec<String> = options.iter().map(|o| o["key"].as_str().unwrap().to_owned()).collect();
        let full: Settings = serde_json::from_value(serde_json::json!({ "is-relay": true })).unwrap();
        assert!(to_object(&full).keys().all(|k| keys.contains(k)));
        for key in &keys {
            let value = match kind(key).as_deref() {
                Some("bool") => serde_json::json!(true),
                Some("number") => serde_json::json!(1),
                Some("list") => serde_json::json!([]),
                // Valid as a path, a string and a multiaddr.
                _ => serde_json::json!("/ip4/127.0.0.1/tcp/1"),
            };
            let result = serde_json::from_value::<Settings>(serde_json::json!({ key: value }));
            assert!(result.is_ok() || key == "ws-listen", "{key}: {result:?}");
        }
    }

    #[test]
    fn external_ips_need_a_port_and_become_quic_and_tcp() {
        let mut settings = Settings { external_ip: Some(vec!["203.0.113.7".parse().unwrap()]), ..Settings::default() };
        assert!(settings.external_addrs().is_err());
        settings.port = Some(4001);
        let addrs: Vec<String> = settings.external_addrs().unwrap().iter().map(ToString::to_string).collect();
        assert_eq!(addrs, ["/ip4/203.0.113.7/udp/4001/quic-v1", "/ip4/203.0.113.7/tcp/4001"]);
    }
}
