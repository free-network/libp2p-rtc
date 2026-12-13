# Relay trust: local flags, a web of trust, and shared bad-relay reports

Nodes pick relays by credit and RTT (DESIGN.md, *Relays and metering*). Nothing stops a relay
that takes reservations and then drops circuits, throttles them, asks for proof-of-work and
doesn't carry what it was paid for, or drops replicator frames. Each node finds that out alone,
and only through failures and backoff, which forgive it again within the hour.

This plan lets a node remember bad relays, and lets the people its user trusts warn it.

## Goals and non-goals

- **Goal:** a node stops using a relay that measurably misbehaves towards it, for longer than a
  backoff, and its user can block a relay by hand.
- **Goal:** a node learns of bad relays from peers its user trusts, before it has to pay for
  the lesson itself.
- **Goal:** Sybils can't move a relay's standing for anyone who doesn't trust them, directly or
  through someone they trust. No global score exists to capture.
- **Goal:** the user decides whom their node trusts. Apps can't add, remove or read trust.
- **Non-goal:** proving misbehaviour to strangers. Most of it can't be proven (below).
- **Non-goal:** reputation for ordinary peers, or trust-based credit (DESIGN.md's "cross-peer
  credit" stays shelved; the trust graph could carry it later).
- **Non-goal:** punishing a relay network-wide. A flag only changes the choices of nodes whose
  users trust the flagger.

## What a node can see, and what it can prove

| misbehaviour | the node sees it | provable to others |
|---|---|---|
| refuses reservations or circuits it announced room for | yes | no (could be load) |
| accepts a reservation, then drops or never connects its circuits | yes | no |
| throttles circuits below its announced limits | yes, roughly | no |
| demands proof-of-work, then refuses or doesn't credit it | yes | partly: the challenge is signed by the relay, the solution is checkable |
| drops replicator frames while others on the same stream get them | yes (gaps) | no |
| signs two announcements that contradict each other (limits, terms) at the same `seq` | yes | yes: both envelopes |

So reports are opinions backed by measurements, not evidence. The only safe way to weigh
opinions is by who gives them: the web of trust.

## Layer 1: local flags

Each node keeps a per-relay record next to the `RelayBook` entry (`relays.json`), from what it
measures itself:

- reservations attempted and accepted, and how long they held;
- circuits through the relay: opened, failed while the reservation held, bytes carried;
- proof-of-work: hashes solved for the relay, and credit it actually granted;
- replicator streams: frames lost (gaps) compared with frames delivered.

From these, a **local score** per relay between 0 (bad) and 1 (good), recomputed as events come
in, with old evidence decaying (a half-life of a few days), so a relay that improves recovers.
New relays start neutral.

- Below a threshold the relay ranks after every other relay (it's still used when it's the only
  one, like a failing relay today).
- Far below, it's **flagged**: the node stops reserving on it and publishing through it until
  the score recovers, bootstrap relays included.
- The user can **block** a relay outright, or **unblock** one, by hand. A manual block never
  decays.

rtc-node shows the scores, flags and blocks in its admin UI and `/admin`, with the
measurements behind each score.

## Layer 2: trust edges

A **trust edge** is the user's statement "I trust peer Y to judge relays", made in rtc-node's
admin UI or config file (`trust.json` in the state dir), never by an app. The node signs it with
its key:

```
TrustEdge { truster: PeerId, trusted: PeerId, weight: 1..=100, issued: unix secs, expires: unix secs }
```

- **Signed envelope** like peer records (domain `libp2p-rtc-trust`, payload type
  `/libp2p-rtc/trust/1`), so anyone can check who said it.
- **Sharing:** a node answers `/libp2p-rtc/trust-exchange/1` (request-response, CBOR) with its
  own trust edges, so peers it's connected to can walk the graph. Edges aren't flooded: who
  trusts whom is the user's business, shown only to peers that ask. (Open question: whether to
  share at all, or only with peers we trust.)
- **Transitive weight:** a node trusts the peers its user trusts with their weight, and the
  peers *they* trust with the product of the two weights, scaled down (say by half). Nothing
  beyond 2 hops counts.
- **Expiry:** edges expire (a year by default) and are re-signed while the user keeps them.
  Revoking deletes the edge and signs a revocation that overrides older copies.

## Layer 3: shared flags

A **flag** is a node's signed opinion of a relay, made automatically when its local score drops
far enough, or by hand when its user blocks a relay:

```
Flag { flagger: PeerId, relay: PeerId, kind: refuses | drops | throttles | pow | replicate | manual,
       measured: { attempts, failures, bytes, hashes, … }, issued: unix secs, expires: unix secs }
```

- **Spreading:** flags go on a gossipsub topic `/libp2p-rtc/relay-flags/1`, and on request
  alongside the relay exchange. Nodes forward flags whatever their trust, so they reach the
  people who'll count them; each node decides what to count.
- **Counting:** a node counts a flag only if the flagger is in its trust set (layer 2), with
  that peer's transitive weight. The **shared score** of a relay is the weighted share of its
  trusted flaggers. A relay's standing is the lower of the local and shared scores.
- **Limits:** one flag per flagger and relay (the newest wins); flags expire (a week by
  default); a node keeps flags only for relays in its `RelayBook`, to bound memory.
- **Unflagging:** when a flagger's local score for the relay recovers, it publishes a newer flag
  with `kind: cleared`.

**Contradicting announcements** are the one provable case: a node that holds two valid
announcements from one relay with the same `seq` and different limits can flag with both
envelopes attached. Those flags count for everyone, trusted or not.

## How the pieces fit the code

- `src/autorelay.rs`: the local record and score next to `KnownRelay`; `rank` uses the combined
  standing; flagged relays are skipped like failing ones.
- `src/trust.rs` (the name is taken by nodetrust today; this would be `src/wot.rs`): trust edges,
  the transitive weights, flag storage and counting.
- `src/lib.rs`: the trust-exchange behaviour, the flags topic, the measurement hooks (circuits
  through relays, metering grants, replicator gaps).
- rtc-node: `trust.json`, the admin UI page (trusted peers, relays with scores, flags and
  blocks), `/admin` fields, and CLI flags to trust and block. No client-protocol requests:
  apps can't change trust.
- Lag watching already measures relay health anonymously; it stays separate (anonymous reports
  can't carry a flagger's identity, and flags must).

## Phases

1. **Local flags and manual blocks.** No network changes. Useful alone.
2. **Trust edges** in rtc-node's admin UI and config, the trust exchange, transitive weights.
3. **Shared flags** on the topic, counted by trust; the provable contradiction flag.

## Open questions

- Should trust edges be shared with any peer that asks, or only with peers the user trusts
  (more private, but a trusted peer's own trust then can't be walked by others)?
- Thresholds and decay: what local score flags a relay, and how fast evidence fades. Lag
  watching's relay health figures could calibrate them.
- A relay that is bad for one node may be fine for others (a broken route between them). Flags
  record what the flagger measured; should counting require flags from several trusted peers
  before a relay is avoided, rather than demoted?
- Browsers: the wasm node has no admin UI and no persistent user beyond localStorage. Does it
  get layer 1 only, or trust edges set through the page's own UI?
