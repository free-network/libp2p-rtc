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
use tor_hsservice::{HsNickname, RunningOnionService};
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
}

/// Placeholder listen address: the real onion address only exists once the service is launched.
pub(crate) fn listen_addr(port: u16) -> Multiaddr {
    Multiaddr::empty().with(Protocol::Onion3(Onion3Addr::from(([0u8; 35], port))))
}

type Event = TransportEvent<Ready<io::Result<DataStream>>, io::Error>;

pub struct TorTransport {
    client: Arc<TorClient<PreferredRuntime>>,
    nickname: HsNickname,
    events_tx: mpsc::UnboundedSender<Event>,
    events_rx: mpsc::UnboundedReceiver<Event>,
    listeners: HashMap<ListenerId, (Arc<RunningOnionService>, tokio::task::JoinHandle<()>)>,
}

impl TorTransport {
    /// Connects to the Tor network; this takes a while on first run (directory download).
    pub async fn bootstrap(config: &OnionConfig) -> io::Result<Self> {
        let nickname = config.nickname.parse::<HsNickname>().map_err(io::Error::other)?;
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
        let client = TorClient::create_bootstrapped(tor_config).await.map_err(io::Error::other)?;
        let (events_tx, events_rx) = mpsc::unbounded_channel();
        Ok(Self { client, nickname, events_tx, events_rx, listeners: HashMap::new() })
    }

    fn launch(&mut self, id: ListenerId, port: u16) -> io::Result<()> {
        let config = OnionServiceConfigBuilder::default()
            .nickname(self.nickname.clone())
            .build()
            .map_err(io::Error::other)?;
        let (service, rend_requests) = self
            .client
            .launch_onion_service(config)
            .map_err(io::Error::other)?
            .ok_or_else(|| io::Error::other("onion service is disabled in the Tor config"))?;
        let hsid = service.onion_address().ok_or_else(|| io::Error::other("onion service has no address"))?;
        let addr = onion_multiaddr(&hsid.display_unredacted().to_string(), port)?;
        tracing::info!(%addr, "onion service launched; reachable once its descriptor is published");

        let events = self.events_tx.clone();
        let _ = events.send(TransportEvent::NewAddress { listener_id: id, listen_addr: addr.clone() });
        let task = tokio::spawn(async move {
            let mut streams = std::pin::pin!(tor_hsservice::handle_rend_requests(rend_requests));
            while let Some(request) = streams.next().await {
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
            let _ = events.send(TransportEvent::ListenerClosed { listener_id: id, reason: Ok(()) });
        });
        self.listeners.insert(id, (service, task));
        Ok(())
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
        match self.listeners.remove(&id) {
            Some((_service, task)) => {
                task.abort(); // dropping the service shuts it down
                true
            }
            None => false,
        }
    }

    fn dial(&mut self, addr: Multiaddr, _opts: DialOpts) -> Result<Self::Dial, TransportError<io::Error>> {
        let Some(Protocol::Onion3(onion)) = addr.iter().next() else {
            return Err(TransportError::MultiaddrNotSupported(addr));
        };
        let host = format!("{}.onion", data_encoding::BASE32_NOPAD.encode(onion.hash()).to_ascii_lowercase());
        let port = onion.port();
        let client = self.client.clone();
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
