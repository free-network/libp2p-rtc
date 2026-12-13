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

From these, a **local score** per relay: (good + 1) / (good + bad + 2), so a new relay starts
at 0.5 and a few failures can't sink it. Every event's weight halves after 3 days, so a relay
that improves recovers. Bad events weigh by kind: proof-of-work not credited and replicator
frames dropped (while the stream went on) count 3, a circuit or reservation failing while the
relay was reachable counts 1, a refused reservation (could be load) counts 0.5.

- **Demoted** below 0.5, with at least 10 events' weight of evidence: it ranks after every other
  relay (it's still used when it's the only one, like a failing relay today).
- **Flagged** below 0.2, with at least 20 events' weight spread over at least an hour (an outage
  can't flag a relay): the node stops reserving on it and publishing through it until the score
  recovers, bootstrap relays included, and publishes a flag (layer 3).
- Start strict and calibrate against lag watching's relay health figures, which show what
  normal failure rates look like.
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
  own trust edges, but only to a peer that proves it trusts the node: the request carries the
  asker's signed edge to the responder, which checks it. A user's graph is visible only to people
  who chose to trust them, and the 2-hop walk still works (I can read the edges of everyone I
  trust). Edges aren't flooded.
- **Transitive weight:** a node trusts the peers its user trusts with their weight, and the
  peers *they* trust with the product of the two weights, scaled down (say by half). Nothing
  beyond 2 hops counts. The user's own edge to a peer wins over second hops to it, and weight 0
  distrusts a peer (local only, never signed): see `plans/relay-selection.md`, §5.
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
  that peer's transitive weight (a direct edge at full weight is 1.0, a second hop at most 0.5).
  - Any trusted flag **demotes** the relay.
  - Flags adding up to at least 1.0 make the node **avoid** it: one fully trusted friend, or two
    peers further out.
  - The node's own experience wins: with a good local score backed by plenty of evidence
    (above 0.8 with at least 20 events' weight), shared flags only demote, never avoid. A relay
    can be bad on someone else's route and fine on ours.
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
- `src/wot.rs`: trust edges, the transitive weights, flag storage and counting (`src/trust.rs`
  is nodetrust).
- `src/lib.rs`: the trust-exchange behaviour, the flags topic, the measurement hooks (circuits
  through relays, metering grants, replicator gaps).
- rtc-node: `trust.json`, the admin UI page (trusted peers, relays with scores, flags and
  blocks), `/admin` fields, and CLI flags to trust and block. No client-protocol requests:
  apps can't change trust.
- Lag watching already measures relay health anonymously; it stays separate (anonymous reports
  can't carry a flagger's identity, and flags must).

## Phases

1. **Local flags and manual blocks (built).** No network changes. Useful alone. It scores what
   can be pinned on a relay: reservations accepted or refused while connected, replicate streams
   taken, refused (`full`/`off`) or cut while the connection stays up, and proof-of-work
   credited, short-changed or rejected. Circuits failing and replicator frames dropped aren't
   scored from ordinary traffic: from one node they look the same as an offline peer or a slow
   reader. The node's own tests score them instead (`plans/relay-selection.md`, §4: helpers dial
   us through our relays; publishers' canaries).
2. **Trust edges (built)** in rtc-node's admin UI (with a graph of the web of trust) and
   `trust.json`, the trust exchange, transitive weights. A node fetches a trusted peer's edges
   when it connects to it and every 10 minutes, connecting if need be.
3. **Shared flags (built)** on the topic, counted by trust; the provable contradiction flag.
   Flags carry the flagger's score and evidence instead of a detailed kind: `scored`,
   `blocked`, `cleared` and `contradiction`. A contradiction is two announcements with the same
   timestamp and different *limits*: addresses can change twice within a second for real.
   Browsers have no trust edges, so of the flags they hear only contradictions count.

## Browsers

Layer 1 only, at first: relay scores kept in localStorage like the peer book, and an SDK call to
block a relay for pages that show the user a button. No trust edges: in a browser the page is
both the app and the user's only control, so letting it set trust would break "the user, never
an app". Later, shared flags could reach browsers through a trust list the user pastes in.

## Decided

- No automatic trust: the node suggests peers (trusted by peers we trust, or ones apps exchange
  real traffic with), and the user confirms each in the admin UI. Anything a rule trusts on its
  own, Sybils can earn cheaply.

- Trust edges are shown only to peers that prove they trust us (the request carries their edge).
- Scores: (good + 1) / (good + bad + 2), 3-day half-life, demote below 0.5 and flag below 0.2
  with enough evidence, bad events weighed by kind.
- Shared flags demote on one trusted flagger and make a node avoid a relay at a total weight of
  1.0, unless its own experience with the relay is clearly good.
- Browsers: layer 1 only.
