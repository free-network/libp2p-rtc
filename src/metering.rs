//! Reciprocity for relaying: signed byte receipts, a bilateral credit ledger, and proof-of-work
//! as an alternative way to pay. See DESIGN.md, "Relays and metering".
//!
//! Units are bytes throughout. A peer's balance with us is what it has given us (bytes it relayed
//! for us, plus bytes bought with proof-of-work) minus what we have given it (bytes we relayed for
//! it). We relay for a peer while `balance + free_allowance > 0`.

use std::collections::HashMap;
use std::time::Duration;

use crate::rt::Instant;

use libp2p::identity::{Keypair, PublicKey};
use libp2p::PeerId;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// "`payer` has sent `bytes` through `relay` so far in `epoch`". Cumulative, so a newer receipt
/// replaces an older one and replaying an old one changes nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub relay: PeerId,
    pub payer: PeerId,
    /// Random per payer run; counters restart at 0 in a new epoch.
    pub epoch: u64,
    pub bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignedReceipt {
    pub receipt: Receipt,
    /// The payer's public key, protobuf-encoded; must hash to `receipt.payer`.
    pub public_key: Vec<u8>,
    pub signature: Vec<u8>,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum MeteringError {
    #[error("receipt signature or key doesn't match its payer")]
    BadSignature,
    #[error("receipt is for relay {0}, not us")]
    WrongRelay(PeerId),
    #[error("receipt for payer {0} came from another peer")]
    WrongPayer(PeerId),
    #[error("unknown or expired proof-of-work challenge")]
    UnknownChallenge,
    #[error("proof-of-work solution doesn't have enough leading zero bits")]
    BadSolution,
    #[error("asked for {0} bytes of credit; the limit per challenge is {1}")]
    TooMuchCredit(u64, u64),
    #[error("too many open proof-of-work challenges; solve or let some expire first")]
    TooManyChallenges,
}

/// Open challenges per payer; bounds what a peer can make a relay remember.
const MAX_OPEN_CHALLENGES: usize = 8;

fn encode<T: Serialize>(value: &T) -> Vec<u8> {
    serde_json::to_vec(value).expect("metering types serialize")
}

impl Receipt {
    pub fn sign(self, keypair: &Keypair) -> SignedReceipt {
        let signature = keypair.sign(&encode(&self)).expect("ed25519/secp256k1/ecdsa keys can sign");
        SignedReceipt { receipt: self, public_key: keypair.public().encode_protobuf(), signature }
    }
}

impl SignedReceipt {
    pub fn verify(&self) -> Result<&Receipt, MeteringError> {
        let key = PublicKey::try_decode_protobuf(&self.public_key).map_err(|_| MeteringError::BadSignature)?;
        if key.to_peer_id() != self.receipt.payer || !key.verify(&encode(&self.receipt), &self.signature) {
            return Err(MeteringError::BadSignature);
        }
        Ok(&self.receipt)
    }
}

/// Find `counter` so that SHA-256(challenge ‖ counter) starts with `difficulty` zero bits.
/// The hash covers `issuer` (the relay it's for) and `payer`, so a solution only pays that relay
/// on that payer's behalf: a peer can't pass on another relay's challenge to have it solved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Challenge {
    pub issuer: PeerId,
    pub payer: PeerId,
    pub nonce: [u8; 16],
    pub difficulty: u8,
    /// Credit granted for a valid solution.
    pub bytes: u64,
}

impl Challenge {
    /// The hasher with the encoded challenge in it. Encoding (JSON, base58 PeerIds) costs far more
    /// than a hash: solving clones this per counter instead of encoding again.
    fn prefix(&self) -> Sha256 {
        let mut hasher = Sha256::new();
        hasher.update(encode(self));
        hasher
    }

    fn solved(&self, prefix: &Sha256, counter: u64) -> bool {
        let mut hasher = prefix.clone();
        hasher.update(counter.to_le_bytes());
        leading_zero_bits(&hasher.finalize()) >= u32::from(self.difficulty)
    }

    pub fn is_solved_by(&self, counter: u64) -> bool {
        self.solved(&self.prefix(), counter)
    }

    /// Brute force; expected 2^difficulty hashes. Run it off the async runtime.
    pub fn solve(&self) -> u64 {
        let prefix = self.prefix();
        (0..).find(|&counter| self.solved(&prefix, counter)).expect("a solution exists below 2^64")
    }

    /// The first solution in `start..start + count`, if any: for solving in slices.
    pub fn solve_in(&self, start: u64, count: u64) -> Option<u64> {
        let prefix = self.prefix();
        (start..start.saturating_add(count)).find(|&counter| self.solved(&prefix, counter))
    }
}

pub(crate) fn leading_zero_bits(hash: &[u8]) -> u32 {
    let mut bits = 0;
    for byte in hash {
        bits += byte.leading_zeros();
        if *byte != 0 {
            break;
        }
    }
    bits
}

/// What a peer has to do to be relayed, set by the relay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Terms {
    /// Credit every peer starts with, so newcomers can connect before they've contributed.
    pub free_allowance: u64,
    /// Exchange rate for proof-of-work: credit per expected hash. A solution at difficulty `d`
    /// is expected to take 2^d hashes. Tune to what a relay's bandwidth is worth vs. CPU time.
    pub pow_bytes_per_hash: u64,
    /// Most credit one challenge can buy, beyond settling a debt; bounds the difficulty (and the
    /// time to solve). A peer that owes more can pay all it owes with one challenge.
    pub max_pow_bytes: u64,
    pub challenge_ttl: Duration,
}

impl Default for Terms {
    fn default() -> Self {
        Self {
            free_allowance: 16 * 1024 * 1024,
            // ~10 M SHA-256/s per core buys ~10 MiB/s of relaying: CPU is cheap next to bandwidth.
            pow_bytes_per_hash: 1,
            max_pow_bytes: 1024 * 1024 * 1024,
            challenge_ttl: Duration::from_secs(10 * 60),
        }
    }
}

impl Terms {
    /// The difficulty, and the credit actually granted (rounded up to a power of two of hashes).
    pub fn price(&self, bytes: u64) -> Result<(u8, u64), MeteringError> {
        if bytes > self.max_pow_bytes {
            return Err(MeteringError::TooMuchCredit(bytes, self.max_pow_bytes));
        }
        let hashes = bytes.div_ceil(self.pow_bytes_per_hash.max(1)).max(1);
        let difficulty = 64 - (hashes - 1).leading_zeros(); // ceil(log2(hashes))
        let granted = (1u64 << difficulty).saturating_mul(self.pow_bytes_per_hash.max(1));
        Ok((difficulty as u8, granted))
    }
}

/// One counterparty's account.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Account {
    /// Bytes we relayed for them by their receipts, from before relays counted themselves: still
    /// owed, but it no longer grows (see `relayed`).
    pub relayed_for_them: HashMap<u64, u64>,
    /// Bytes they sent through us, as a relay (circuits and onion pipes): counted by us.
    #[serde(default)]
    pub relayed: u64,
    /// Bytes they relayed for us, from the receipts we issued: latest count per our epoch.
    pub relayed_for_us: HashMap<u64, u64>,
    /// Credit they bought from us with proof-of-work.
    pub pow_credit: u64,
    /// Credit we bought from them with proof-of-work.
    #[serde(default)]
    pub pow_paid: u64,
    /// Bytes we replicated for them, as a relay (see `replicate`): counted by us, no receipts.
    #[serde(default)]
    pub replicated: u64,
    /// Bytes we piped back to them from an onion address, as a relay (see `onionrelay`): counted
    /// by us, no receipts. What they send through the pipe they pay with receipts.
    #[serde(default)]
    pub piped_for_them: u64,
    /// Bytes they piped back to us from an onion address: the same count, kept by us.
    #[serde(default)]
    pub piped_for_us: u64,
    /// Proof-of-work we solved for them this hour: (Unix hour, hashes).
    #[serde(default)]
    pub pow_hour: (u64, u64),
}

/// The current Unix hour, for [`Ledger::spend_pow`].
pub fn unix_hour() -> u64 {
    crate::rt::SystemTime::now().duration_since(crate::rt::UNIX_EPOCH).map_or(0, |d| d.as_secs() / 3600)
}

/// Hashes of proof-of-work we solve for one relay per hour, about 2 CPU-minutes natively. Past it,
/// we stop paying that relay until the hour is over, so a greedy or broken one can't keep us busy.
pub const POW_BUDGET: u64 = 1 << 31;

impl Account {
    /// Positive: they've given us more than we've given them.
    pub fn balance(&self) -> i128 {
        let given: u64 = self.relayed_for_us.values().sum::<u64>().saturating_add(self.pow_credit).saturating_add(self.piped_for_us);
        let taken: u64 = self
            .relayed_for_them
            .values()
            .sum::<u64>()
            .saturating_add(self.relayed)
            .saturating_add(self.pow_paid)
            .saturating_add(self.replicated)
            .saturating_add(self.piped_for_them);
        i128::from(given) - i128::from(taken)
    }
}

/// Bilateral ledger: our view of every peer we've relayed for or been relayed by. Serializable
/// so the app can persist it; the free allowance is per peer, so wiping it only helps newcomers.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Ledger {
    pub accounts: HashMap<PeerId, Account>,
    #[serde(skip)]
    challenges: HashMap<[u8; 16], (Challenge, Option<Instant>)>,
}

impl Ledger {
    /// Takes a challenge of `difficulty` (2^difficulty hashes) from this `hour`'s budget for
    /// `relay`. If it doesn't fit, takes nothing, marks the budget spent and returns false.
    pub fn spend_pow(&mut self, relay: PeerId, difficulty: u8, hour: u64) -> bool {
        let spent = &mut self.accounts.entry(relay).or_default().pow_hour;
        if spent.0 != hour {
            *spent = (hour, 0);
        }
        let hashes = 1u64.checked_shl(difficulty.into()).unwrap_or(u64::MAX);
        if spent.1.saturating_add(hashes) > POW_BUDGET {
            spent.1 = POW_BUDGET;
            return false;
        }
        spent.1 += hashes;
        true
    }

    /// Whether this `hour`'s proof-of-work budget for `relay` is spent.
    pub fn pow_budget_spent(&self, relay: &PeerId, hour: u64) -> bool {
        self.accounts.get(relay).is_some_and(|a| a.pow_hour.0 == hour && a.pow_hour.1 >= POW_BUDGET)
    }

    pub fn balance(&self, peer: &PeerId) -> i128 {
        self.accounts.get(peer).map_or(0, Account::balance)
    }

    /// Whether we (as a relay) should accept another reservation or circuit from `peer`.
    pub fn may_relay_for(&self, peer: &PeerId, terms: &Terms) -> bool {
        self.balance(peer) + i128::from(terms.free_allowance) > 0
    }

    /// Whether a circuit `peer` sends on may go on: a whole allowance past [`Ledger::may_relay_for`],
    /// so a peer that pays when refused (or told `PAY`) has time to, before anything is cut.
    pub fn may_keep_relaying(&self, peer: &PeerId, terms: &Terms) -> bool {
        self.balance(peer) + 2 * i128::from(terms.free_allowance) > 0
    }

    /// Records bytes `peer` sent through us, as a relay.
    pub fn record_relayed(&mut self, peer: PeerId, bytes: u64) {
        let account = self.accounts.entry(peer).or_default();
        account.relayed = account.relayed.saturating_add(bytes);
    }

    /// Checks a receipt a payer sent us (we're the relay). Payers send them for relays from before
    /// relays counted themselves; we charge what we count (`record_relayed`), not what they say.
    pub fn check_receipt(us: PeerId, from: PeerId, signed: &SignedReceipt) -> Result<(), MeteringError> {
        let receipt = signed.verify()?;
        if receipt.relay != us {
            return Err(MeteringError::WrongRelay(receipt.relay));
        }
        if receipt.payer != from {
            return Err(MeteringError::WrongPayer(receipt.payer));
        }
        Ok(())
    }

    /// Records a receipt we issued to `relay` for bytes it carried for us.
    pub fn record_issued(&mut self, receipt: &Receipt) {
        let seen = self.accounts.entry(receipt.relay).or_default().relayed_for_us.entry(receipt.epoch).or_default();
        *seen = (*seen).max(receipt.bytes);
    }

    /// Issues a single-use proof-of-work challenge worth (about) `bytes` of credit: at most
    /// `max_pow_bytes`, or all the payer owes us if that's more. Asking for more gets the most
    /// allowed; the challenge says how much it's worth.
    pub fn issue_challenge(&mut self, us: PeerId, payer: PeerId, bytes: u64, terms: &Terms) -> Result<Challenge, MeteringError> {
        let owed = u64::try_from(-self.balance(&payer)).unwrap_or(0);
        let limit = Terms { max_pow_bytes: terms.max_pow_bytes.max(owed), ..terms.clone() };
        let (difficulty, granted) = limit.price(bytes.min(limit.max_pow_bytes))?;
        let mut nonce = [0u8; 16];
        getrandom::fill(&mut nonce).expect("OS randomness");
        let challenge = Challenge { issuer: us, payer, nonce, difficulty, bytes: granted };
        let now = Instant::now();
        self.challenges.retain(|_, (_, expires)| expires.is_none_or(|e| e > now));
        if self.challenges.values().filter(|(c, _)| c.payer == payer).count() >= MAX_OPEN_CHALLENGES {
            return Err(MeteringError::TooManyChallenges);
        }
        self.challenges.insert(nonce, (challenge.clone(), now.checked_add(terms.challenge_ttl)));
        Ok(challenge)
    }

    /// Records bytes we replicated for `peer`, as a relay.
    pub fn record_replicated(&mut self, peer: PeerId, bytes: u64) {
        self.accounts.entry(peer).or_default().replicated += bytes;
    }

    /// Records bytes we piped back to `peer` from an onion address, as a relay.
    pub fn record_piped_for(&mut self, peer: PeerId, bytes: u64) {
        let account = self.accounts.entry(peer).or_default();
        account.piped_for_them = account.piped_for_them.saturating_add(bytes);
    }

    /// Records bytes `relay` piped back to us from an onion address.
    pub fn record_piped_by(&mut self, relay: PeerId, bytes: u64) {
        let account = self.accounts.entry(relay).or_default();
        account.piped_for_us = account.piped_for_us.saturating_add(bytes);
    }

    /// Records credit we bought from `relay` with proof-of-work.
    pub fn record_paid(&mut self, relay: PeerId, bytes: u64) {
        self.accounts.entry(relay).or_default().pow_paid += bytes;
    }

    /// What we owe `peer`: how much more it has given us than we gave it (0 if nothing).
    pub fn debt(&self, peer: &PeerId) -> u64 {
        u64::try_from(self.balance(peer).max(0)).unwrap_or(u64::MAX)
    }

    /// Our remaining credit with a relay offering `terms`, as far as our receipts tell.
    pub fn credit_left(&self, relay: &PeerId, terms: &Terms) -> i128 {
        i128::from(terms.free_allowance) - self.balance(relay)
    }

    /// Checks a solution and credits the payer. Each challenge pays out once.
    pub fn redeem(&mut self, from: PeerId, nonce: [u8; 16], counter: u64) -> Result<u64, MeteringError> {
        let Some((challenge, expires)) = self.challenges.get(&nonce) else {
            return Err(MeteringError::UnknownChallenge);
        };
        if challenge.payer != from || expires.is_some_and(|e| e <= Instant::now()) {
            return Err(MeteringError::UnknownChallenge);
        }
        if !challenge.is_solved_by(counter) {
            return Err(MeteringError::BadSolution);
        }
        let (challenge, _) = self.challenges.remove(&nonce).expect("checked above");
        self.accounts.entry(from).or_default().pow_credit += challenge.bytes;
        Ok(challenge.bytes)
    }
}

/// Wire protocol between a relayed peer and its relay (`/libp2p-rtc/metering/1`, CBOR).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum Request {
    Receipt(SignedReceipt),
    Challenge { bytes: u64 },
    Solution { nonce: [u8; 16], counter: u64 },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum Response {
    Accepted,
    Challenge(Challenge),
    Credited { bytes: u64 },
    Rejected(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids() -> (Keypair, PeerId, PeerId) {
        let payer = Keypair::generate_ed25519();
        let payer_id = payer.public().to_peer_id();
        (payer, payer_id, PeerId::random())
    }

    #[test]
    fn receipts_are_checked_but_the_relay_charges_what_it_counts() {
        let (payer, payer_id, relay) = ids();
        let mut ledger = Ledger::default();
        let receipt = |bytes| Receipt { relay, payer: payer_id, epoch: 7, bytes }.sign(&payer);

        assert_eq!(Ledger::check_receipt(relay, payer_id, &receipt(1000)), Ok(()));
        let mut forged = receipt(1);
        forged.receipt.bytes = 0;
        assert_eq!(Ledger::check_receipt(relay, payer_id, &forged), Err(MeteringError::BadSignature));
        assert_eq!(Ledger::check_receipt(PeerId::random(), payer_id, &receipt(9)), Err(MeteringError::WrongRelay(relay)));
        assert_eq!(Ledger::check_receipt(relay, PeerId::random(), &receipt(9)), Err(MeteringError::WrongPayer(payer_id)));

        // A payer that sends no receipts (or understates them) is charged all the same.
        ledger.record_relayed(payer_id, 1500);
        assert_eq!(ledger.balance(&payer_id), -1500);
    }

    #[test]
    fn circuits_are_cut_a_whole_allowance_after_admission_stops() {
        let (_, payer_id, _) = ids();
        let terms = Terms { free_allowance: 1000, ..Terms::default() };
        let mut ledger = Ledger::default();
        ledger.record_relayed(payer_id, 1500);
        assert!(!ledger.may_relay_for(&payer_id, &terms), "no new circuits");
        assert!(ledger.may_keep_relaying(&payer_id, &terms), "time to pay before the circuit is cut");
        ledger.record_relayed(payer_id, 500);
        assert!(!ledger.may_keep_relaying(&payer_id, &terms));
    }

    #[test]
    fn piped_bytes_count_on_both_sides() {
        let (_, payer_id, relay) = ids();
        let terms = Terms { free_allowance: 1000, ..Terms::default() };
        let (mut at_relay, mut at_payer) = (Ledger::default(), Ledger::default());
        at_relay.record_piped_for(payer_id, 1500);
        at_payer.record_piped_by(relay, 1500);
        assert_eq!(at_relay.balance(&payer_id), -1500);
        assert!(!at_relay.may_relay_for(&payer_id, &terms), "the return path uses up the allowance");
        assert_eq!(at_payer.debt(&relay), 1500, "the payer sees the same debt, and pays it");
    }

    #[test]
    fn allowance_then_debt_then_pow_repays() {
        let (_, payer_id, relay) = ids();
        let terms = Terms { free_allowance: 1000, pow_bytes_per_hash: 64, ..Terms::default() };
        let mut ledger = Ledger::default();
        assert!(ledger.may_relay_for(&payer_id, &terms), "newcomers get the allowance");

        ledger.record_relayed(payer_id, 5000);
        assert!(!ledger.may_relay_for(&payer_id, &terms), "4000 bytes over the allowance");

        let challenge = ledger.issue_challenge(relay, payer_id, 8000, &terms).unwrap();
        assert_eq!((challenge.difficulty, challenge.bytes), (7, 8192), "8000/64 → 2^7 hashes");
        let counter = challenge.solve();
        assert_eq!(ledger.redeem(PeerId::random(), challenge.nonce, counter), Err(MeteringError::UnknownChallenge));
        assert_eq!(ledger.redeem(payer_id, challenge.nonce, counter), Ok(8192));
        assert_eq!(ledger.redeem(payer_id, challenge.nonce, counter), Err(MeteringError::UnknownChallenge), "single use");
        assert!(ledger.may_relay_for(&payer_id, &terms));
        assert_eq!(ledger.balance(&payer_id), 8192 - 5000);
    }

    /// Solving hashes the encoded challenge once; the digest is still SHA-256(challenge ‖ counter).
    #[test]
    fn solutions_hash_the_challenge_and_counter() {
        let (_, payer_id, relay) = ids();
        let challenge = Challenge { issuer: relay, payer: payer_id, nonce: [7; 16], difficulty: 16, bytes: 1 << 16 };
        let counter = challenge.solve();
        let mut hasher = Sha256::new();
        hasher.update(encode(&challenge));
        hasher.update(counter.to_le_bytes());
        assert!(leading_zero_bits(&hasher.finalize()) >= 16);
        assert_eq!(challenge.solve_in(0, counter + 1), Some(counter));
    }

    #[test]
    fn wrong_solutions_are_rejected() {
        let (_, payer_id, relay) = ids();
        let terms = Terms { pow_bytes_per_hash: 1, ..Terms::default() };
        let mut ledger = Ledger::default();
        let challenge = ledger.issue_challenge(relay, payer_id, 1 << 12, &terms).unwrap();
        let wrong = (0..).find(|&c| !challenge.is_solved_by(c)).unwrap();
        assert_eq!(ledger.redeem(payer_id, challenge.nonce, wrong), Err(MeteringError::BadSolution));
        // A solution is bound to the relay and payer it was issued for.
        let other_relay = Challenge { issuer: PeerId::random(), ..challenge.clone() };
        let other_payer = Challenge { payer: PeerId::random(), ..challenge.clone() };
        let digest = |c: &Challenge| c.prefix().finalize();
        assert_ne!(digest(&challenge), digest(&other_relay));
        assert_ne!(digest(&challenge), digest(&other_payer));
        let capped = Ledger::default().issue_challenge(relay, payer_id, terms.max_pow_bytes * 4, &terms).unwrap();
        assert_eq!(capped.bytes, terms.max_pow_bytes, "asking for more than allowed gets the most allowed");
        for _ in 1..MAX_OPEN_CHALLENGES {
            ledger.issue_challenge(relay, payer_id, 1, &terms).unwrap();
        }
        assert_eq!(ledger.issue_challenge(relay, payer_id, 1, &terms), Err(MeteringError::TooManyChallenges));
    }

    #[test]
    fn one_challenge_settles_a_debt_beyond_the_per_challenge_limit() {
        let (_, payer_id, relay) = ids();
        let terms = Terms { free_allowance: 0, pow_bytes_per_hash: 1024, max_pow_bytes: 4096, ..Terms::default() };
        let mut ledger = Ledger::default();
        ledger.record_relayed(payer_id, 100_000);
        let challenge = ledger.issue_challenge(relay, payer_id, 100_000, &terms).unwrap();
        assert!(challenge.bytes >= 100_000, "the whole debt in one challenge: {}", challenge.bytes);
        assert_eq!(ledger.redeem(payer_id, challenge.nonce, challenge.solve()), Ok(challenge.bytes));
        assert!(ledger.balance(&payer_id) >= 0);
        // Out of debt, the per-challenge limit applies again.
        let next = ledger.issue_challenge(relay, payer_id, 100_000, &terms).unwrap();
        assert_eq!(next.bytes, 4096);
    }

    #[test]
    fn issued_receipts_count_as_credit_from_the_relay() {
        let (_, payer_id, relay) = ids();
        let mut ledger = Ledger::default();
        ledger.record_issued(&Receipt { relay, payer: payer_id, epoch: 3, bytes: 700 });
        ledger.record_issued(&Receipt { relay, payer: payer_id, epoch: 3, bytes: 500 });
        assert_eq!(ledger.balance(&relay), 700, "the relay carried 700 bytes for us");
        let json = serde_json::to_string(&ledger).unwrap();
        let restored: Ledger = serde_json::from_str(&json).unwrap();
        assert_eq!(restored.balance(&relay), 700);
    }

    #[test]
    fn solving_in_slices_finds_the_same_solution() {
        let relay = libp2p::identity::Keypair::generate_ed25519().public().to_peer_id();
        let challenge = Challenge { issuer: relay, payer: relay, nonce: [3; 16], difficulty: 10, bytes: 1024 };
        let whole = challenge.solve();
        let sliced = (0..).step_by(100).find_map(|start| challenge.solve_in(start, 100)).unwrap();
        assert_eq!(sliced, whole);
    }

    #[test]
    fn leading_zeros() {
        assert_eq!(leading_zero_bits(&[0, 0, 0b0001_0000, 0xff]), 19);
        assert_eq!(leading_zero_bits(&[0xff]), 0);
    }

    #[test]
    fn proof_of_work_per_relay_and_hour_is_capped() {
        let (mut ledger, relay, other) = (Ledger::default(), PeerId::random(), PeerId::random());
        assert!(ledger.spend_pow(relay, 30, 7) && ledger.spend_pow(relay, 30, 7));
        assert!(!ledger.spend_pow(relay, 1, 7), "nothing left");
        assert!(ledger.pow_budget_spent(&relay, 7) && !ledger.pow_budget_spent(&other, 7));
        assert!(!ledger.spend_pow(other, 32, 7), "too big for any hour");
        assert!(ledger.spend_pow(relay, 30, 8) && !ledger.pow_budget_spent(&relay, 8), "a new hour");
        assert!(!ledger.spend_pow(relay, 64, 9));
    }
}
