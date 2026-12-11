//! nodetrust (github.com/mkg20001/rust-libp2p-nodetrust): once we're publicly reachable, get a
//! CA-signed certificate for `ip4-1-2-3-4.<zone>` names from an issuer, serve secure websockets
//! with it, and publish those addresses, so browsers, which can only dial `/tls/ws`, reach us
//! directly. Renewed in place before it expires.

use std::net::IpAddr;
use std::path::PathBuf;
use std::time::Duration;

use libp2p::multiaddr::Protocol;
use libp2p::{Multiaddr, PeerId, StreamProtocol};
use nodetrust::client::{self, Host, Ports};
use nodetrust::wss::CertHandle;

use crate::{discovery, rt, Node, WeakNode};

/// The public issuer (zone `nt.libp2p-nodetrust.dev`).
pub const DEFAULT_ISSUER: &str =
    "/dns4/issue.nt.libp2p-nodetrust.dev/tcp/25893/p2p/12D3KooWLXaMncRkTG9GtCMLnUsTRw1A6VVZoWDqK6XGSKMFGgoC";
/// A fixed port, so a relay's browser address stays the same across restarts.
pub const DEFAULT_LISTEN: [&str; 2] = ["/ip4/0.0.0.0/tcp/4443/tls/ws", "/ip6/::/tcp/4443/tls/ws"];

/// Settings for [`crate::Config::nodetrust`].
#[derive(Debug, Clone)]
pub struct Nodetrust {
    /// The issue server, `/…/p2p/<id>`.
    pub issuer: Multiaddr,
    /// Where the certificate and its key are kept (`cert.json`, `tls.key`).
    pub state_dir: PathBuf,
    /// Where to serve secure websockets, e.g. `/ip4/0.0.0.0/tcp/4443/tls/ws`: an IPv4 and an IPv6
    /// address, for `ip4-…` and `ip6-…` names.
    pub listen: Vec<Multiaddr>,
}

impl Nodetrust {
    pub fn new(state_dir: PathBuf) -> Self {
        Self {
            issuer: DEFAULT_ISSUER.parse().expect("valid issuer address"),
            state_dir,
            listen: DEFAULT_LISTEN.iter().map(|a| a.parse().expect("valid listen address")).collect(),
        }
    }
}

/// How often we check whether we're reachable yet, and whether the certificate is due.
const CHECK: Duration = Duration::from_secs(60);
const CRYPTOS: [&str; 2] = ["ecdsa-p256", "rsa"];

struct Requests(Node);

impl Host for Requests {
    fn peer_id(&self) -> PeerId {
        self.0.peer_id()
    }

    async fn open(&self, addr: &Multiaddr, protocol: StreamProtocol) -> anyhow::Result<libp2p::Stream> {
        let peer = match addr.iter().last() {
            Some(libp2p::multiaddr::Protocol::P2p(peer)) => peer,
            _ => anyhow::bail!("{addr} doesn't end in /p2p/<id>"),
        };
        self.0.dial(peer, vec![addr.clone()]).await?;
        Ok(self.0.open_stream(peer, protocol).await?)
    }
}

pub(crate) fn spawn(node: WeakNode, config: Nodetrust, cert: CertHandle) {
    rt::spawn(async move {
        if let Err(e) = run(node, config, cert).await {
            tracing::warn!("nodetrust: {e:#}");
        }
    });
}

async fn run(node: WeakNode, config: Nodetrust, handle: CertHandle) -> anyhow::Result<()> {
    std::fs::create_dir_all(&config.state_dir)?;
    let cryptos = CRYPTOS.iter().map(|c| nodetrust::tlskey::parse_crypto(c)).collect::<anyhow::Result<Vec<_>>>()?;
    // Proof servers vouch for the address they see us at, and the names only help if browsers
    // can reach us there: wait until we're publicly reachable.
    let ips = loop {
        let Some(node) = node.upgrade() else { return Ok(()) };
        let ips = public_ips(&node).await?;
        if !ips.is_empty() {
            break ips;
        }
        drop(node);
        rt::sleep(CHECK).await;
    };
    let due = |c: &client::CertState| nodetrust::tlskey::renew_due(c.not_before_ms, c.not_after_ms, nodetrust::proof::now_ms());
    // A certificate from a previous run names the IP we had then.
    let mut cert = match client::load_state(&config.state_dir).filter(|c| !due(c) && names_one_of(c, &ips)) {
        Some(cert) => cert,
        None => {
            let Some(node) = node.upgrade() else { return Ok(()) };
            client::obtain_retrying(&Requests(node), &config.issuer, &cryptos, &config.state_dir).await
        }
    };
    client::install(&handle, &cert, &config.state_dir)?;
    let mut ports = Ports::default();
    {
        let Some(node) = node.upgrade() else { return Ok(()) };
        for addr in &config.listen {
            // A host without IPv6 can't listen there; its names then go without that family.
            match node.listen(addr.clone()).await {
                Ok(listening) => _ = ports.listening(&listening),
                Err(e) => tracing::warn!(%addr, "nodetrust: can't serve secure websockets here: {e}"),
            }
        }
    }
    tracing::info!(name = %cert.cn, "nodetrust: serving secure websockets");
    let mut advertised: Option<Vec<Multiaddr>> = None;
    loop {
        let Some(node) = node.upgrade() else { return Ok(()) };
        let ips = public_ips(&node).await?;
        // Renew when due, and as soon as our IP isn't the one the certificate names.
        if !ips.is_empty() && (due(&cert) || !names_one_of(&cert, &ips)) {
            match client::obtain(&Requests(node.clone()), &config.issuer, &cryptos, &config.state_dir).await {
                Ok(renewed) => {
                    cert = renewed;
                    client::install(&handle, &cert, &config.state_dir)?;
                    tracing::info!(name = %cert.cn, "nodetrust: obtained a new certificate");
                }
                Err(e) => tracing::warn!("nodetrust: getting a new certificate failed: {e:#}"),
            }
        }
        // Advertise our names only while they point at us: withdrawn they also stop counting as
        // reachable, so we keep holding relay reservations.
        let addrs = if names_one_of(&cert, &ips) { client::external_addrs(&cert, &ports) } else { Vec::new() };
        if advertised.as_ref() != Some(&addrs) {
            tracing::info!(?addrs, "nodetrust: advertising");
            node.set_trusted_addrs(addrs.clone()).await?;
            advertised = Some(addrs);
        }
        drop(node);
        rt::sleep(CHECK).await;
    }
}

/// Whether one of the certificate's names is for one of `ips`.
fn names_one_of(cert: &client::CertState, ips: &[IpAddr]) -> bool {
    cert.altnames.iter().filter_map(|n| nodetrust::names::parse_ip_label(n.split('.').next()?)).any(|ip| ips.contains(&ip))
}

/// Our confirmed public IP addresses (not our nodetrust names, which would count themselves).
async fn public_ips(node: &Node) -> crate::Result<Vec<IpAddr>> {
    let (_, external) = node.listen_and_external_addrs().await?;
    Ok(external
        .iter()
        .filter(|a| discovery::publicly_reachable(a))
        .filter_map(|a| a.iter().find_map(|p| match p {
            Protocol::Ip4(ip) => Some(IpAddr::V4(ip)),
            Protocol::Ip6(ip) => Some(IpAddr::V6(ip)),
            _ => None,
        }))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_certificate_counts_only_for_the_ip_it_names() {
        let cert = client::CertState {
            cn: "abc.nt.example".into(),
            altnames: vec!["ip4-203-0-113-7.nt.example".into(), "ip6-2001-db8-0-0-0-0-0-1.nt.example".into()],
            not_before_ms: 0,
            not_after_ms: 0,
            from_cache: false,
            issuer: String::new(),
            chain: String::new(),
        };
        assert!(names_one_of(&cert, &["198.51.100.1".parse().unwrap(), "203.0.113.7".parse().unwrap()]));
        assert!(names_one_of(&cert, &["2001:db8::1".parse().unwrap()]));
        assert!(!names_one_of(&cert, &["203.0.113.8".parse().unwrap()]));
        assert!(!names_one_of(&cert, &[]));
    }
}
