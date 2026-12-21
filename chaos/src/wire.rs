//! The payload header (chaos/schema.md), a seeded PRNG, and small helpers.

use sha2::{Digest, Sha256};

pub const MAGIC: &[u8; 4] = b"CHAO";
const HEADER: usize = 4 + 8 + 8 + 8 + 8;

pub fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

pub fn sha256(data: &[u8]) -> Vec<u8> {
    Sha256::digest(data).to_vec()
}

/// A stable 64-bit hash, for seeding per agent.
pub fn hash64(data: &[u8]) -> u64 {
    u64::from_be_bytes(sha256(data)[..8].try_into().unwrap())
}

pub fn hex(n: u64) -> String {
    format!("{n:016x}")
}

pub struct Header {
    pub uid: u64,
    pub seq: u64,
    pub ts: u64,
}

impl Header {
    pub fn build(&self, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(HEADER + payload.len());
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&self.uid.to_be_bytes());
        out.extend_from_slice(&self.seq.to_be_bytes());
        out.extend_from_slice(&self.ts.to_be_bytes());
        out.extend_from_slice(&sha256(payload)[..8]);
        out.extend_from_slice(payload);
        out
    }

    /// The header and payload, if `data` starts with one; `matches` checks the payload's hash.
    pub fn parse(data: &[u8]) -> Option<(Header, &[u8])> {
        if data.len() < HEADER || &data[..4] != MAGIC {
            return None;
        }
        let word = |i: usize| u64::from_be_bytes(data[i..i + 8].try_into().unwrap());
        Some((Header { uid: word(4), seq: word(12), ts: word(20) }, &data[HEADER - 8..]))
    }

    /// `rest` is what `parse` returned: the hash prefix, then the payload.
    pub fn matches(&self, rest: &[u8]) -> bool {
        rest.len() >= 8 && sha256(&rest[8..])[..8] == rest[..8]
    }
}

/// SplitMix64: seeded, so a run's workload repeats with its seed.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Rng {
        Rng(seed)
    }

    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// In `lo..hi`; `lo` if the range is empty.
    pub fn range(&mut self, lo: u64, hi: u64) -> u64 {
        if hi <= lo { lo } else { lo + self.next() % (hi - lo) }
    }

    pub fn bytes(&mut self, len: usize) -> Vec<u8> {
        let mut out = Vec::with_capacity(len + 8);
        while out.len() < len {
            out.extend_from_slice(&self.next().to_le_bytes());
        }
        out.truncate(len);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn headers_round_trip_and_catch_corruption() {
        let message = Header { uid: 7, seq: 3, ts: 99 }.build(b"payload");
        let (header, rest) = Header::parse(&message).unwrap();
        assert_eq!((header.uid, header.seq, header.ts), (7, 3, 99));
        assert!(header.matches(rest));
        let mut bad = message.clone();
        *bad.last_mut().unwrap() ^= 1;
        let (header, rest) = Header::parse(&bad).unwrap();
        assert!(!header.matches(rest));
        assert!(Header::parse(b"nope").is_none());
    }

    #[test]
    fn the_rng_repeats_with_its_seed() {
        let (mut a, mut b) = (Rng::new(1), Rng::new(1));
        assert_eq!(a.bytes(100), b.bytes(100));
        assert!((0..1000).all(|_| (5..9).contains(&a.range(5, 9))));
    }
}
