//! App signatures: a node signs data for its apps with its identity key, so peers can tell that
//! the data comes from that `PeerId`. Every signed message starts with a fixed prefix and the
//! app's domain, so no app signature can pass for one of the node's own (peer records, relay
//! announcements, flags) or for another app's.

use libp2p::identity::{Keypair, PublicKey};
use libp2p::PeerId;

use crate::{Error, Result};

const PREFIX: &[u8] = b"libp2p-rtc app signature\0";

/// What the node signs for `domain` (it starts with `/`, e.g. `/freeseek/directory/1`) and
/// `data`: `"libp2p-rtc app signature\0" || u32be(len(domain)) || domain || data`.
/// Verifiers without libp2p rebuild it and check the ed25519 signature over it.
pub fn message(domain: &str, data: &[u8]) -> Result<Vec<u8>> {
    if !domain.starts_with('/') || domain.len() > 256 || domain.chars().any(char::is_control) {
        return Err(Error::BadDomain(format!("{domain:?}: must start with / and be at most 256 printable characters")));
    }
    let mut message = Vec::with_capacity(PREFIX.len() + 4 + domain.len() + data.len());
    message.extend_from_slice(PREFIX);
    message.extend_from_slice(&(domain.len() as u32).to_be_bytes());
    message.extend_from_slice(domain.as_bytes());
    message.extend_from_slice(data);
    Ok(message)
}

pub(crate) fn sign(keypair: &Keypair, domain: &str, data: &[u8]) -> Result<Vec<u8>> {
    keypair.sign(&message(domain, data)?).map_err(|e| Error::BadDomain(format!("signing failed: {e}")))
}

/// The public key a `PeerId` inlines: ed25519 ids carry theirs (identity multihash).
pub fn public_key(peer: &PeerId) -> Option<PublicKey> {
    let multihash = peer.as_ref();
    (multihash.code() == 0).then(|| PublicKey::try_decode_protobuf(multihash.digest()).ok()).flatten()
}

/// Whether `signature` is `peer`'s app signature over `domain` and `data`. False for peers whose
/// id doesn't carry their key (RSA), and for bad domains.
pub fn verify(peer: &PeerId, domain: &str, data: &[u8], signature: &[u8]) -> bool {
    let (Some(key), Ok(message)) = (public_key(peer), message(domain, data)) else { return false };
    key.verify(&message, signature)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signatures_verify_for_their_peer_and_domain_only() {
        let key = Keypair::generate_ed25519();
        let peer = key.public().to_peer_id();
        let sig = sign(&key, "/app/x/1", b"data").unwrap();
        assert!(verify(&peer, "/app/x/1", b"data", &sig));
        assert!(!verify(&peer, "/app/y/1", b"data", &sig));
        assert!(!verify(&peer, "/app/x/1", b"date", &sig));
        assert!(!verify(&Keypair::generate_ed25519().public().to_peer_id(), "/app/x/1", b"data", &sig));
        assert!(sign(&key, "no-slash", b"").is_err());
        // Plain ed25519 over `message`, for verifiers without libp2p.
        let raw = key.clone().try_into_ed25519().unwrap().public().to_bytes();
        let vk = ed25519_dalek::VerifyingKey::from_bytes(&raw).unwrap();
        let sig = ed25519_dalek::Signature::from_slice(&sig).unwrap();
        vk.verify_strict(&message("/app/x/1", b"data").unwrap(), &sig).unwrap();
    }
}
