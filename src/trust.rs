//! nodetrust (github.com/mkg20001/rust-libp2p-nodetrust): once we're publicly reachable, get a
//! CA-signed certificate for `ip4-1-2-3-4.<zone>` names from an issuer, serve secure websockets
//! with it, and publish those addresses, so browsers, which can only dial `/tls/ws`, reach us
//! directly. Renewed in place before it expires.

use std::path::PathBuf;
use std::time::Duration;

use libp2p::{Multiaddr, PeerId, StreamProtocol};
use nodetrust::client::{self, Host, Ports};
use nodetrust::wss::CertHandle;

use crate::{discovery, rt, Node, WeakNode};

/// The public issuer (zone `nt.libp2p-nodetrust.dev`).
pub const DEFAULT_ISSUER: &str =
    "/dns4/issue.nt.libp2p-nodetrust.dev/tcp/25893/p2p/12D3KooWLXaMncRkTG9GtCMLnUsTRw1A6VVZoWDqK6XGSKMFGgoC";
/// A fixed port, so a relay's browser address stays the same across restarts.
pub const DEFAULT_LISTEN: &str = "/ip4/0.0.0.0/tcp/4443/tls/ws";

/// Settings for [`crate::Config::nodetrust`].
#[derive(Debug, Clone)]
pub struct Nodetrust {
    /// The issue server, `/…/p2p/<id>`.
    pub issuer: Multiaddr,
    /// Where the certificate and its key are kept (`cert.json`, `tls.key`).
    pub state_dir: PathBuf,
    /// Where to serve secure websockets, e.g. `/ip4/0.0.0.0/tcp/4443/tls/ws`.
    pub listen: Multiaddr,
}

impl Nodetrust {
    pub fn new(state_dir: PathBuf) -> Self {
        Self {
            issuer: DEFAULT_ISSUER.parse().expect("valid issuer address"),
            state_dir,
            listen: DEFAULT_LISTEN.parse().expect("valid listen address"),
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
    loop {
        let Some(node) = node.upgrade() else { return Ok(()) };
        let (_, external) = node.listen_and_external_addrs().await?;
        if external.iter().any(discovery::publicly_reachable) {
            break;
        }
        drop(node);
        rt::sleep(CHECK).await;
    }
    let due = |c: &client::CertState| nodetrust::tlskey::renew_due(c.not_before_ms, c.not_after_ms, nodetrust::proof::now_ms());
    let mut cert = match client::load_state(&config.state_dir).filter(|c| !due(c)) {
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
        ports.listening(&node.listen(config.listen.clone()).await?);
        node.set_trusted_addrs(client::external_addrs(&cert, &ports)).await?;
    }
    tracing::info!(name = %cert.cn, "nodetrust: serving secure websockets");
    loop {
        rt::sleep(CHECK).await;
        let Some(node) = node.upgrade() else { return Ok(()) };
        if !due(&cert) {
            continue;
        }
        match client::obtain(&Requests(node.clone()), &config.issuer, &cryptos, &config.state_dir).await {
            Ok(renewed) => {
                cert = renewed;
                client::install(&handle, &cert, &config.state_dir)?;
                node.set_trusted_addrs(client::external_addrs(&cert, &ports)).await?;
                tracing::info!(name = %cert.cn, "nodetrust: renewed the certificate");
            }
            Err(e) => tracing::warn!("nodetrust: renewal failed, keeping the old certificate: {e:#}"),
        }
    }
}
