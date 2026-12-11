//! Behaviours only native builds have: hole punching, AutoNAT, UPnP and mDNS need sockets a
//! browser doesn't give. On wasm each is libp2p's no-op behaviour, always off, so `Behaviour`
//! has the same fields everywhere.

use libp2p::multiaddr::Protocol;
use libp2p::{Multiaddr, PeerId};

/// Whether a browser page should dial `addr` (not a relay circuit: those go through their relay).
/// Only secure websockets to a DNS name can work: certificates name hosts, not IPs, and an
/// https page can't open plain websockets. Dialling a private or loopback address from a public
/// page also makes Chrome ask for "local network access". The exception: a page served from
/// loopback (development, tests) may use plain websockets on loopback.
#[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))] // used by wasm builds; tested natively
pub(crate) fn browser_dialable(addr: &Multiaddr, page_on_loopback: bool) -> bool {
    let mut parts = addr.iter();
    let host = parts.next();
    let (tls, ws) = parts.fold((false, false), |(tls, ws), p| match p {
        Protocol::Tls => (true, ws),
        Protocol::Ws(_) => (tls, true),
        Protocol::Wss(_) => (true, true),
        _ => (tls, ws),
    });
    if !ws {
        return false;
    }
    match host {
        Some(Protocol::Dns(name) | Protocol::Dns4(name) | Protocol::Dns6(name) | Protocol::Dnsaddr(name)) => {
            let local = name == "localhost" || name.ends_with(".localhost") || name.ends_with(".local");
            if local { page_on_loopback } else { tls }
        }
        Some(Protocol::Ip4(ip)) => page_on_loopback && ip.is_loopback() && !tls,
        Some(Protocol::Ip6(ip)) => page_on_loopback && ip.is_loopback() && !tls,
        _ => false,
    }
}

/// Whether this page is served from loopback (`localhost`, `127.0.0.1`, `[::1]`).
#[cfg(target_arch = "wasm32")]
pub(crate) fn page_on_loopback() -> bool {
    let get = |target: &wasm_bindgen::JsValue, key: &str| js_sys::Reflect::get(target, &key.into()).ok();
    let host = get(&js_sys::global(), "location").and_then(|l| get(&l, "hostname")).and_then(|h| h.as_string()).unwrap_or_default();
    host == "localhost" || host.ends_with(".localhost") || host == "[::1]" || host == "::1" || host.starts_with("127.")
}

/// Refuses, without touching the network, the addresses [`browser_dialable`] rules out.
#[cfg(target_arch = "wasm32")]
pub(crate) struct BrowserDialable<T> {
    pub inner: T,
    pub page_on_loopback: bool,
}

#[cfg(target_arch = "wasm32")]
impl<T: libp2p::core::Transport + Unpin> libp2p::core::Transport for BrowserDialable<T> {
    type Output = T::Output;
    type Error = T::Error;
    type ListenerUpgrade = T::ListenerUpgrade;
    type Dial = T::Dial;

    fn listen_on(&mut self, id: libp2p::core::transport::ListenerId, addr: Multiaddr) -> Result<(), libp2p::core::transport::TransportError<Self::Error>> {
        self.inner.listen_on(id, addr)
    }

    fn remove_listener(&mut self, id: libp2p::core::transport::ListenerId) -> bool {
        self.inner.remove_listener(id)
    }

    fn dial(&mut self, addr: Multiaddr, opts: libp2p::core::transport::DialOpts) -> Result<Self::Dial, libp2p::core::transport::TransportError<Self::Error>> {
        if !browser_dialable(&addr, self.page_on_loopback) {
            return Err(libp2p::core::transport::TransportError::MultiaddrNotSupported(addr));
        }
        self.inner.dial(addr, opts)
    }

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<libp2p::core::transport::TransportEvent<Self::ListenerUpgrade, Self::Error>> {
        std::pin::Pin::new(&mut self.inner).poll(cx)
    }
}

#[cfg(not(target_arch = "wasm32"))]
mod imp {
    use super::PeerId;
    use libp2p::{autonat, dcutr, mdns, upnp};

    pub(crate) type Dcutr = dcutr::Behaviour;
    pub(crate) type AutonatClient = autonat::v2::client::Behaviour;
    pub(crate) type AutonatServer = autonat::v2::server::Behaviour;
    pub(crate) type Upnp = upnp::tokio::Behaviour;
    pub(crate) type Mdns = mdns::tokio::Behaviour;

    pub(crate) fn dcutr(peer: PeerId) -> Option<Dcutr> {
        Some(dcutr::Behaviour::new(peer))
    }

    pub(crate) fn autonat_client() -> Option<AutonatClient> {
        Some(AutonatClient::default())
    }

    pub(crate) fn autonat_server() -> Option<AutonatServer> {
        Some(AutonatServer::default())
    }

    pub(crate) fn upnp() -> Option<Upnp> {
        Some(Upnp::default())
    }

    pub(crate) fn mdns(peer: PeerId) -> Option<Mdns> {
        match mdns::tokio::Behaviour::new(mdns::Config::default(), peer) {
            Ok(mdns) => Some(mdns),
            Err(e) => {
                tracing::warn!(error = %e, "mDNS unavailable; not looking for peers on the local network");
                None
            }
        }
    }
}

#[cfg(target_arch = "wasm32")]
mod imp {
    use super::PeerId;
    use libp2p::swarm::dummy;

    pub(crate) type Dcutr = dummy::Behaviour;
    pub(crate) type AutonatClient = dummy::Behaviour;
    pub(crate) type AutonatServer = dummy::Behaviour;
    pub(crate) type Upnp = dummy::Behaviour;
    pub(crate) type Mdns = dummy::Behaviour;

    pub(crate) fn dcutr(_: PeerId) -> Option<Dcutr> {
        None
    }

    pub(crate) fn autonat_client() -> Option<AutonatClient> {
        None
    }

    pub(crate) fn autonat_server() -> Option<AutonatServer> {
        None
    }

    pub(crate) fn upnp() -> Option<Upnp> {
        None
    }

    pub(crate) fn mdns(_: PeerId) -> Option<Mdns> {
        None
    }
}

pub(crate) use imp::*;

#[cfg(test)]
mod tests {
    use super::browser_dialable;

    #[test]
    fn browsers_dial_secure_websockets_by_name_only() {
        let ok = |a: &str, loopback: bool| browser_dialable(&a.parse().unwrap(), loopback);
        let relay = "/p2p/12D3KooWSmjaPQihdewZJfqxdDP2GMBmgSZrWw3SVwX2yKdy7USt";
        assert!(ok(&format!("/dns4/ip4-65-21-82-174.nt.libp2p-nodetrust.dev/tcp/4443/tls/ws{relay}"), false));
        assert!(ok("/dns6/ip6-2a01-4f9-1a-90eb.nt.libp2p-nodetrust.dev/tcp/4443/wss", false));
        // Bare IPs: no certificate names them, and private ones prompt for local network access.
        assert!(!ok("/ip4/10.0.0.10/tcp/4443/tls/ws", false));
        assert!(!ok("/ip4/65.21.82.174/tcp/4443/tls/ws", false));
        assert!(!ok("/ip6/2a01:4f9:1a:90eb::1/tcp/4443/tls/ws", false));
        assert!(!ok("/ip4/127.0.0.1/tcp/7700/ws", false));
        assert!(!ok("/dns4/example.org/tcp/80/ws", false), "plain websockets from an https page");
        assert!(!ok("/ip4/65.21.82.174/udp/4001/quic-v1", false));
        // A page on loopback (development, tests) reaches a local relay.
        assert!(ok("/ip4/127.0.0.1/tcp/7700/ws", true));
        assert!(ok("/dns4/localhost/tcp/7700/ws", true));
        assert!(!ok("/dns4/localhost/tcp/7700/ws", false));
        assert!(!ok("/ip4/192.168.1.2/tcp/7700/ws", true));
    }
}
