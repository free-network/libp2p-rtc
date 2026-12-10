//! Behaviours only native builds have: hole punching, AutoNAT, UPnP and mDNS need sockets a
//! browser doesn't give. On wasm each is libp2p's no-op behaviour, always off, so `Behaviour`
//! has the same fields everywhere.

use libp2p::PeerId;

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
