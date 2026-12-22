//! Tor transport on Arti: dials `/onion3/<addr>:<port>` and listens as an onion service.
//! The byte streams get the same Noise + yamux upgrade as TCP, so channels work unchanged.

use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arti_client::config::TorClientConfigBuilder;
use arti_client::{DataStream, TorClient};
use futures::future::{self, BoxFuture, Ready};
use futures::StreamExt;
use libp2p::core::transport::{DialOpts, ListenerId, TransportError, TransportEvent};
use libp2p::core::Transport;
use libp2p::multiaddr::{Multiaddr, Onion3Addr, Protocol};
use safelog::DisplayRedacted;
use tokio::sync::mpsc;
use tor_cell::relaycell::msg::Connected;
use tor_hsservice::config::OnionServiceConfigBuilder;
use tor_hsservice::{HsNickname, RunningOnionService, StreamRequest};
use tor_proto::stream::IncomingStreamRequest;
use tor_rtcompat::PreferredRuntime;

/// Where Arti keeps its state, and which onion service this node hosts.
#[derive(Debug, Clone)]
pub struct OnionConfig {
    /// Keys and guard state. Keep it: the onion address is derived from the key stored here.
    pub state_dir: PathBuf,
    pub cache_dir: PathBuf,
    /// Names the service's key in the keystore; one per node sharing a state dir.
    pub nickname: String,
    /// Virtual port peers dial on the onion address.
    pub port: u16,
    /// Extra Arti configuration (TOML), e.g. the authorities of a private test network.
    /// `state_dir` and `cache_dir` above override whatever storage it sets.
    pub config_file: Option<PathBuf>,
    /// Tests and sandboxes only: never contact the Tor network, host no onion service, and fail
    /// onion dials. A node like that can't be reached over Tor.
    pub offline: bool,
    /// A running Tor client to use instead of starting one from the settings above (which then
    /// only name the onion service: `nickname`, `port`). One Arti client per state dir: a node
    /// restarted in the same process, or a second node, must share it.
    pub tor: Option<Tor>,
    /// Tests only: onion relaying (see [`crate::onionrelay`]) connects here over plain TCP
    /// instead of to the onion address over Tor.
    #[doc(hidden)]
    pub pipe_to: Option<std::net::SocketAddr>,
}

impl OnionConfig {
    /// Arti's state and cache under `dir`, the service on port 4001.
    pub fn in_dir(dir: impl Into<PathBuf>) -> Self {
        let dir = dir.into();
        Self {
            state_dir: dir.join("state"),
            cache_dir: dir.join("cache"),
            nickname: "libp2p-rtc".into(),
            port: 4001,
            config_file: None,
            offline: false,
            tor: None,
            pipe_to: None,
        }
    }
}

/// Placeholder listen address: the real onion address only exists once the service is launched.
pub(crate) fn listen_addr(port: u16) -> Multiaddr {
    Multiaddr::empty().with(Protocol::Onion3(Onion3Addr::from(([0u8; 35], port))))
}

type Event = TransportEvent<Ready<io::Result<DataStream>>, io::Error>;

pub struct TorTransport {
    tor: Tor,
    nickname: HsNickname,
    events_tx: mpsc::UnboundedSender<Event>,
    events_rx: mpsc::UnboundedReceiver<Event>,
    listeners: HashMap<ListenerId, tokio::task::JoinHandle<()>>,
}

impl TorTransport {
    pub async fn start(config: &OnionConfig) -> io::Result<Self> {
        let nickname = config.nickname.parse::<HsNickname>().map_err(io::Error::other)?;
        let tor = match &config.tor {
            Some(tor) => tor.clone(),
            None => Tor::start(config).await?,
        };
        let (events_tx, events_rx) = mpsc::unbounded_channel();
        Ok(Self { tor, nickname, events_tx, events_rx, listeners: HashMap::new() })
    }

    pub fn offline(&self) -> bool {
        self.tor.offline
    }

    /// The Tor client it dials with.
    pub(crate) fn client(&self) -> Tor {
        self.tor.clone()
    }

    /// Starts serving the onion service in the background: `NewAddress` once it has its
    /// address. The service itself belongs to the [`Tor`] handle, so a node restarted in this
    /// process takes over the running one (Arti locks a service's state while it runs).
    fn launch(&mut self, id: ListenerId, port: u16) -> io::Result<()> {
        let (tor, nickname, events) = (self.tor.clone(), self.nickname.clone(), self.events_tx.clone());
        let task = tokio::spawn(async move {
            let closed = |reason| TransportEvent::ListenerClosed { listener_id: id, reason };
            let (service, requests) = match tor.service(&nickname) {
                Ok(running) => running,
                Err(e) => return drop(events.send(closed(Err(e)))),
            };
            let addr = match service.onion_address().ok_or_else(|| io::Error::other("onion service has no address")).and_then(|hsid| onion_multiaddr(&hsid.display_unredacted().to_string(), port)) {
                Ok(addr) => addr,
                Err(e) => return drop(events.send(closed(Err(e)))),
            };
            tracing::info!(%addr, "onion service launched; reachable once its descriptor is published");
            let _ = events.send(TransportEvent::NewAddress { listener_id: id, listen_addr: addr.clone() });
            // A previous node's listener lets go of the requests once its task is aborted.
            let mut requests = requests.lock().await;
            while let Some(request) = requests.next().await {
                // Answer BEGIN on our port only; anything else ends the circuit, like other onion services.
                let ours = matches!(request.request(), IncomingStreamRequest::Begin(b) if b.port().get() == port);
                if !ours {
                    let _ = request.shutdown_circuit();
                    continue;
                }
                match request.accept(Connected::new_empty()).await {
                    Ok(stream) => {
                        let incoming = TransportEvent::Incoming {
                            listener_id: id,
                            upgrade: future::ready(Ok(stream)),
                            local_addr: addr.clone(),
                            // The remote is anonymous; Noise tells us its PeerId after the upgrade.
                            send_back_addr: addr.clone(),
                        };
                        if events.send(incoming).is_err() {
                            return;
                        }
                    }
                    Err(e) => tracing::debug!(error = %e, "accepting an onion stream failed"),
                }
            }
            let _ = events.send(closed(Ok(())));
        });
        self.listeners.insert(id, task);
        Ok(())
    }
}

impl Drop for TorTransport {
    /// Stops listening; the services keep running while the [`Tor`] handle lives.
    fn drop(&mut self) {
        for task in self.listeners.values() {
            task.abort();
        }
    }
}

type Requests = Arc<tokio::sync::Mutex<Pin<Box<dyn futures::Stream<Item = StreamRequest> + Send>>>>;
type Services = Arc<std::sync::Mutex<HashMap<HsNickname, (Arc<RunningOnionService>, Requests)>>>;

/// A Tor client (Arti), shared by clones.
#[derive(Clone)]
pub struct Tor {
    /// `None` when offline: no Arti at all, so nothing touches the network or the disk.
    client: Option<Arc<TorClient<PreferredRuntime>>>,
    offline: bool,
    /// Running onion services by nickname, with their incoming stream requests.
    services: Services,
    /// Bootstraps in the background until the last clone is gone.
    _bootstrapping: Option<Arc<AbortOnDrop>>,
}

impl std::fmt::Debug for Tor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tor").field("offline", &self.offline).finish_non_exhaustive()
    }
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Tor {
    /// Opens Arti's state without waiting for the Tor network: bootstrapping (slow on first run,
    /// the directory download) goes on in the background, and onion dials wait for it.
    pub async fn start(config: &OnionConfig) -> io::Result<Self> {
        crate::ensure_crypto_provider();
        if config.offline {
            return Ok(Self { client: None, offline: true, services: Arc::default(), _bootstrapping: None });
        }
        let tor_config = match &config.config_file {
            None => TorClientConfigBuilder::from_directories(&config.state_dir, &config.cache_dir)
                .build()
                .map_err(io::Error::other)?,
            Some(file) => {
                use tor_config::sources::{ConfigurationSource, MustRead};
                let mut sources = tor_config::ConfigurationSources::new_empty();
                sources.push_source(ConfigurationSource::from_path(file), MustRead::MustRead);
                // Later sources win: our storage directories over the file's.
                let storage = format!(
                    "[storage]\nstate_dir = {:?}\ncache_dir = {:?}\n",
                    config.state_dir.display().to_string(),
                    config.cache_dir.display().to_string(),
                );
                sources.push_source(ConfigurationSource::from_verbatim(storage), MustRead::MustRead);
                let tree = sources.load().map_err(io::Error::other)?;
                tor_config::resolve::<arti_client::TorClientConfig>(&tree).map_err(io::Error::other)?
            }
        };
        let client = TorClient::builder().config(tor_config).create_unbootstrapped_async().await.map_err(io::Error::other)?;
        let bootstrapping = Some(Arc::new(AbortOnDrop(tokio::spawn(bootstrap(client.clone())))));
        Ok(Self { client: Some(client), offline: false, services: Arc::default(), _bootstrapping: bootstrapping })
    }

    /// The same Tor client, whose circuits are never shared with this one's: activity through
    /// the two can't be linked on the Tor network. Its onion services are its own.
    pub fn isolated(&self) -> Self {
        Self { client: self.client.as_ref().map(|c| c.isolated_client()), services: Arc::default(), ..self.clone() }
    }

    /// The onion service named `nickname`, launched on first use.
    fn service(&self, nickname: &HsNickname) -> io::Result<(Arc<RunningOnionService>, Requests)> {
        let mut services = self.services.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(running) = services.get(nickname) {
            return Ok(running.clone());
        }
        let config = OnionServiceConfigBuilder::default().nickname(nickname.clone()).build().map_err(io::Error::other)?;
        let client = self.client.as_ref().ok_or_else(|| io::Error::other("Tor is offline (OnionConfig::offline)"))?;
        let (service, rend_requests) = client
            .launch_onion_service(config)
            .map_err(io::Error::other)?
            .ok_or_else(|| io::Error::other("onion services are disabled in the Tor config"))?;
        let requests: Requests = Arc::new(tokio::sync::Mutex::new(Box::pin(tor_hsservice::handle_rend_requests(rend_requests))));
        services.insert(nickname.clone(), (service.clone(), requests.clone()));
        Ok((service, requests))
    }

    /// A stream to `host` (a `….onion` name or a clearnet host) on `port`, through Tor.
    pub async fn connect(&self, host: &str, port: u16) -> io::Result<DataStream> {
        let client = self.client.as_ref().ok_or_else(|| io::Error::other("Tor is offline (OnionConfig::offline)"))?;
        client.connect((host, port)).await.map_err(io::Error::other)
    }

    /// Serves plain streams on `port` of the onion service `nickname` (its key, so its address,
    /// lives in the state dir): returns the service's `….onion` name and the incoming streams.
    pub fn serve(&self, nickname: &str, port: u16) -> io::Result<(String, mpsc::Receiver<DataStream>)> {
        let nickname = nickname.parse::<HsNickname>().map_err(io::Error::other)?;
        let (service, requests) = self.service(&nickname)?;
        let onion = service.onion_address().ok_or_else(|| io::Error::other("onion service has no address"))?;
        let (tx, rx) = mpsc::channel(64);
        tokio::spawn(async move {
            let mut requests = requests.lock().await;
            while let Some(request) = requests.next().await {
                let ours = matches!(request.request(), IncomingStreamRequest::Begin(b) if b.port().get() == port);
                if !ours {
                    let _ = request.shutdown_circuit();
                    continue;
                }
                match request.accept(Connected::new_empty()).await {
                    Ok(stream) => {
                        if tx.send(stream).await.is_err() {
                            return;
                        }
                    }
                    Err(e) => tracing::debug!(error = %e, "accepting an onion stream failed"),
                }
            }
        });
        Ok((onion.display_unredacted().to_string(), rx))
    }

    /// Stops the onion service named `nickname` (once no node listens on it any more).
    pub fn stop_service(&self, nickname: &str) {
        if let Ok(nickname) = nickname.parse::<HsNickname>() {
            self.services.lock().unwrap_or_else(|e| e.into_inner()).remove(&nickname);
        }
    }
}

/// Retries until connected to the Tor network; dials and the onion service need it.
async fn bootstrap(client: Arc<TorClient<PreferredRuntime>>) {
    let mut wait = std::time::Duration::from_secs(10);
    loop {
        match client.bootstrap().await {
            Ok(()) => return tracing::info!("connected to the Tor network"),
            Err(e) => tracing::warn!(error = %e, retry_in = ?wait, "connecting to the Tor network failed"),
        }
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(std::time::Duration::from_secs(10 * 60));
    }
}

/// `xyz….onion` + port → `/onion3/xyz…:port`.
fn onion_multiaddr(onion: &str, port: u16) -> io::Result<Multiaddr> {
    let name = onion.trim_end_matches(".onion").to_ascii_uppercase();
    let bytes = data_encoding::BASE32_NOPAD.decode(name.as_bytes()).map_err(io::Error::other)?;
    let hash: [u8; 35] = bytes.try_into().map_err(|_| io::Error::other("onion address isn't 35 bytes"))?;
    Ok(Multiaddr::empty().with(Protocol::Onion3(Onion3Addr::from((hash, port)))))
}

impl Transport for TorTransport {
    type Output = DataStream;
    type Error = io::Error;
    type ListenerUpgrade = Ready<io::Result<DataStream>>;
    type Dial = BoxFuture<'static, io::Result<DataStream>>;

    fn listen_on(&mut self, id: ListenerId, addr: Multiaddr) -> Result<(), TransportError<io::Error>> {
        match addr.iter().next() {
            Some(Protocol::Onion3(onion)) if onion.hash() == &[0u8; 35] => {
                self.launch(id, onion.port()).map_err(TransportError::Other)
            }
            _ => Err(TransportError::MultiaddrNotSupported(addr)),
        }
    }

    fn remove_listener(&mut self, id: ListenerId) -> bool {
        self.listeners.remove(&id).map(|task| task.abort()).is_some()
    }

    fn dial(&mut self, addr: Multiaddr, _opts: DialOpts) -> Result<Self::Dial, TransportError<io::Error>> {
        let Some(Protocol::Onion3(onion)) = addr.iter().next() else {
            return Err(TransportError::MultiaddrNotSupported(addr));
        };
        // A circuit through a relay's onion address is the relay transport's: it reaches the relay
        // through us. Taken here, it would just connect to the relay.
        if addr.iter().any(|p| p == Protocol::P2pCircuit) {
            return Err(TransportError::MultiaddrNotSupported(addr));
        }
        let host = format!("{}.onion", data_encoding::BASE32_NOPAD.encode(onion.hash()).to_ascii_lowercase());
        let port = onion.port();
        let Some(client) = self.tor.client.clone() else {
            return Err(TransportError::Other(io::Error::other("Tor is offline (OnionConfig::offline)")));
        };
        Ok(Box::pin(async move { client.connect((host, port)).await.map_err(io::Error::other) }))
    }

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Event> {
        match self.events_rx.poll_recv(cx) {
            Poll::Ready(Some(event)) => Poll::Ready(event),
            // We hold a sender ourselves, so the channel never closes.
            Poll::Ready(None) | Poll::Pending => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Found by the chaos lab (plans/chaos-net.md): a Tor-only node dialling a peer through a
    /// relay's onion address reached the relay instead ("Unexpected peer ID").
    #[tokio::test]
    async fn circuits_through_an_onion_relay_are_left_to_the_relay_transport() {
        let dir = std::env::temp_dir().join("libp2p-rtc-tor-circuit-test");
        let mut transport = TorTransport::start(&OnionConfig { offline: true, ..OnionConfig::in_dir(dir) }).await.unwrap();
        let relay = onion_multiaddr("pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion", 4001).unwrap();
        let peer = libp2p::PeerId::random();
        let circuit = relay.clone().with(Protocol::P2p(libp2p::PeerId::random())).with(Protocol::P2pCircuit).with(Protocol::P2p(peer));
        let opts = DialOpts { role: libp2p::core::Endpoint::Dialer, port_use: libp2p::core::transport::PortUse::New };
        assert!(matches!(transport.dial(circuit, opts), Err(TransportError::MultiaddrNotSupported(_))));
        // A plain onion address is ours (offline here, so it fails, but not as unsupported).
        assert!(matches!(transport.dial(relay, opts), Err(TransportError::Other(_))));
    }

    #[test]
    fn onion_address_round_trip() {
        let onion = "pg6mmjiyjmcrsslvykfwnntlaru7p5svn6y2ymmju6nubxndf4pscryd.onion";
        let addr = onion_multiaddr(onion, 4001).unwrap();
        let Some(Protocol::Onion3(parsed)) = addr.iter().next() else { panic!("not onion3: {addr}") };
        assert_eq!(parsed.port(), 4001);
        let back = format!("{}.onion", data_encoding::BASE32_NOPAD.encode(parsed.hash()).to_ascii_lowercase());
        assert_eq!(back, onion);
    }
}
