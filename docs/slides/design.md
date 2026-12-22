---
marp: true
theme: default
paginate: true
size: 16:9
title: libp2p-rtc for contributors
description: The protocol and the moving parts of libp2p-rtc, rtc-node and the browser SDK
footer: libp2p-rtc · contributor deck
style: |
  :root {
    --accent: #0f6b5c;
    --accent-soft: #e6f3f0;
    --ink: #1d2733;
    --muted: #5b6b7c;
  }
  section {
    font-family: "DejaVu Sans", "Helvetica Neue", Arial, sans-serif;
    font-size: 23px;
    color: var(--ink);
    padding: 44px 60px 52px 60px;
    background: #ffffff;
  }
  h1 { color: var(--accent); font-size: 40px; margin-bottom: 0.3em; }
  h2 { color: var(--accent); font-size: 32px; margin: 0 0 0.45em 0; }
  h3 { color: var(--ink); font-size: 25px; margin: 0.3em 0; }
  strong { color: #0b4a40; }
  code { font-size: 0.86em; background: #f1f4f7; padding: 0 0.2em; border-radius: 3px; }
  pre { font-size: 17px; line-height: 1.3; }
  pre code { background: transparent; padding: 0; }
  table { font-size: 18px; border-collapse: collapse; margin: 0.2em 0; }
  th { background: var(--accent-soft); color: var(--ink); }
  th, td { padding: 4px 10px; }
  ul, ol { margin: 0.2em 0; }
  li { margin: 0.12em 0; }
  blockquote { border-left: 5px solid var(--accent); color: var(--muted); font-size: 0.92em; margin: 0.4em 0; padding: 0.1em 0.8em; }
  /* Mermaid diagrams (rendered to SVG by build.sh): fill the box, keep the
     aspect ratio. A slide with text sets a smaller --dh in a scoped style. */
  img[alt="diagram"] { display: block; margin: 0 auto; width: 100%; height: var(--dh, 540px); object-fit: contain; }
  p:has(> img[alt="diagram"]) { margin: 0.1em 0; }
  footer { color: #9aa8b6; font-size: 13px; }
  section::after { color: #9aa8b6; font-size: 14px; }
  section.divider { background: var(--accent); color: #fff; justify-content: center; }
  section.divider h1 { color: #fff; font-size: 52px; }
  section.divider p { color: #d4ece6; font-size: 26px; }
  section.divider footer, section.divider::after { color: #a9d6cb; }
  section.divider code { background: rgba(255,255,255,0.18); color: #fff; }
  section.title { justify-content: center; }
  section.title h1 { font-size: 58px; }
  section.small { font-size: 20px; }
  section.small table { font-size: 16px; }
  .cols { display: grid; grid-template-columns: minmax(0, 1fr) minmax(0, 1fr); gap: 28px; }
  .muted { color: var(--muted); }
---

<!-- _class: title -->
<!-- _paginate: skip -->
<!-- _footer: "" -->

# libp2p-rtc

### A peer-to-peer link layer that stands in for WebRTC

For contributors: the protocol, the moving parts, and why they are built that way.

<span class="muted">Source of truth: <a href="https://github.com/free-network/libp2p-rtc/blob/trunk/DESIGN.md">DESIGN.md</a>, <a href="https://github.com/free-network/libp2p-rtc/blob/trunk/PROTOCOL.md">PROTOCOL.md</a> and the code. This deck follows the code where they differ.</span>

<!--
Each section maps to a part of DESIGN.md or PROTOCOL.md (named on the slides).
Rebuild with docs/slides/build.sh. Keep it current with the code (AGENTS.md rule).
-->

---

## Agenda

<div class="cols">
<div>

1. What it is, and why libp2p
2. The repository
3. The node: one task owns the swarm
4. Connecting: direct, relayed, hole punched
5. Finding peers: records, DHT, hints, mesh
6. Relays, credit and proof-of-work
7. Replicator streams

</div>
<div>

8. Channels and resumption
9. Tor, always on
10. rtc-node and its client protocol (v1–v3)
11. Self-update and rollback; the Android app
12. Browsers: wasm and nodetrust
13. Lag watching
14. Tests, CI and releases

</div>
</div>

---

## What libp2p-rtc is

A Rust library (`libp2p_rtc`) on rust-libp2p that gives apps what WebRTC gives them:

- **direct, encrypted connections** between two peers named by `PeerId`;
- **NAT traversal**: hole punching, and relaying through volunteer peers when that fails;
- **message channels**: reliable, ordered, surviving reconnects;
- **one-to-many live streams** through relays (replicator streams).

Three ways to use it:

| | what | where |
|---|---|---|
| Rust library | `Node`, `Channel`, `Event` | `src/` |
| `rtc-node` | a standalone node apps drive over a WebSocket | `src/bin/rtc-node/` |
| `@libp2p-rtc/web` | the same node compiled to wasm, for browsers | `web/` |

First consumer: **Spore** (its radio and data channels).

---

## Why libp2p, not WebRTC or the Freenet transport

<span class="muted">DESIGN.md, "Why libp2p"</span>

- **WebRTC** needs STUN/TURN servers we don't run, SDP plumbing, and isn't in every webview (WebKitGTK).
- **Freenet's transport** is internal to the node: no relay fallback, no unreliable path, an unauthenticated dialler.
- **libp2p** ships the pieces WebRTC gets from ICE/DTLS/SCTP, as a library:

| WebRTC | libp2p-rtc |
|---|---|
| `RTCPeerConnection` | a libp2p connection to a `PeerId` (QUIC or TCP, maybe relayed) |
| SDP offer/answer | a *hint*: the peer's signed addresses, or nothing (lookup by id) |
| STUN | `identify` (observed address) + AutoNAT v2 |
| TURN | Circuit Relay v2 on volunteer peers, metered |
| ICE checks | direct dial, else via relay, then DCUtR upgrades to direct |
| DTLS | Noise (TCP) / TLS 1.3 (QUIC): both sides authenticated by key |
| `RTCDataChannel` | `Channel`: one stream per channel, resumable messages |

---

<!-- _class: small -->

## The repository

<style scoped>table { font-size: 14px; } th, td { padding: 2px 8px; }</style>

| path | what |
|---|---|
| `src/lib.rs` | `Node`, `Config`, the swarm task and its event loop, relay limits |
| `src/channel.rs` | message channels: framing, ACK window, resumption |
| `src/discovery.rs`, `src/mesh.rs` | peer records (gossipsub, DHT, hints), peer exchange, the mesh |
| `src/announce.rs`, `src/autorelay.rs` | relay announcements, the `RelayBook`, reservations, relay scores |
| `src/wot.rs` | the web of trust: signed trust edges, weights, the trust exchange |
| `src/relaytest.rs` | relay tests: helpers dial us through our relays |
| `src/metering.rs` | receipts, the credit ledger, proof-of-work |
| `src/replicate.rs` | replicator streams: relay hub, publisher, subscriber, tickets |
| `src/tor.rs`, `src/onionrelay.rs` | the Tor transport on Arti, onion services; relays piping onion connections for browsers |
| `src/trust.rs` | nodetrust certificates for `/tls/ws` |
| `src/probe.rs` | lag probes |
| `src/rt.rs`, `src/platform.rs` | tokio natively, the page's event loop in wasm; native-only no-ops |
| `src/bin/rtc-node/` | the WebSocket server, sessions, auth (v3), admin UI, self-update; `jni.rs`: the same program as the Android app's library |
| `src/bin/rtc-demo.rs` | signalling server and echo peers for the NixOS VM test |
| `web/` | wasm bindings and the TypeScript SDK |
| `collector/` | the lag collector (`rtc-collector`) |
| `android/` | the Android app: rtc-node in the background, dashboard, access for other apps |
| `nix/` | NixOS modules (relay, collector), the NAT VM test, a private Tor network |
| `examples/` | the video call app, Docker Compose files |
| `vendor/` | patched `libp2p-stream`, `libp2p-quic`, `libp2p-relay`, `yamux`: each has a `PATCHED.md` |

---

<!-- _class: divider -->

# The node

`src/lib.rs`: one task owns the swarm

---

## Architecture

```mermaid
flowchart TB
  app["App (Rust, rtc-node, wasm)"] -- "async methods" --> node["Node (Clone handle)"]
  node -- commands --> task["swarm task (event loop)"]
  task -. "Event stream" .-> app
  node -. "channels: streams directly" .-> st["libp2p-stream"]
  task --> swarm["libp2p Swarm"]
  st --- swarm
  swarm --- t["transports<br/>TCP + Noise + yamux · QUIC<br/>WebSocket · Tor"]
  swarm --- b["behaviours<br/>relay client + server · DCUtR · identify<br/>AutoNAT v2 · ping (3 lost: close) · gossipsub · Kademlia<br/>UPnP · mDNS · request-response"]
```

<style scoped>img[alt="diagram"] { --dh: 430px; }</style>

The `Node` handle sends commands over a channel, so the API is plain async methods. Channels bypass the task: `libp2p-stream` hands out streams directly.

---

## Wire protocols

<style scoped>table { font-size: 15px; } th, td { padding: 3px 8px; }</style>

Everything a node speaks besides libp2p's own:

| protocol | kind | for |
|---|---|---|
| `/libp2p-rtc/peers/1` | gossipsub topic | signed peer records |
| `/libp2p-rtc/relays/1` | gossipsub topic | signed relay announcements |
| `/libp2p-rtc/relay-flags/1` | gossipsub topic | signed relay flags, counted only from trusted peers |
| `/libp2p-rtc/kad/1` | Kademlia | peer records by id (separate from IPFS's DHT) |
| `/libp2p-rtc/pex/2` (`/1`) | request-response, CBOR | peer exchange: signed records of 16 peers from the other's book (`/1`: unsigned) |
| `/libp2p-rtc/trust-exchange/1` | request-response, CBOR | trust edges, shown only to peers that prove they trust us |
| `/libp2p-rtc/relay-exchange/1` | request-response, CBOR | signed relay announcements a peer has heard, on request |
| `/libp2p-rtc/metering/1` | request-response | receipts, credit challenges and proofs |
| `/libp2p-rtc/replicate/2` (`/1`) | stream | replicator streams (`/2`: headers) |
| `/libp2p-rtc/probe/1` | raw stream | lag probes |
| `/libp2p-rtc/relay-test/1` | raw stream | a helper dials us through our relay and sends a nonce: tests the reservation |
| `/libp2p-rtc/onion-relay/1` | raw stream | a relay dials an onion address over Tor for a browser and pipes it |
| app protocols, e.g. `/spore/radio/1` | stream | channels (`messages`, `live` or `raw` framing) |

Full wire formats: PROTOCOL.md.

---

<!-- _class: divider -->

# Connecting

DESIGN.md, "Connecting"

---

## Direct, relayed, then hole punched

```mermaid
sequenceDiagram
  participant A as Caller (NAT)
  participant R as Relay
  participant B as Callee (NAT)
  B->>R: reserve slot (Circuit Relay v2)
  Note over R,B: B publishes /p2p/R/p2p-circuit/p2p/B
  A->>R: connect, wait for identify (learn own public address)
  A->>R: dial circuit to B
  R->>B: relayed connection
  B->>A: DCUtR: exchange observed addresses (over the circuit)
  A-->>B: simultaneous dials
  Note over A,B: on success: HolePunched, relayed connection closed,<br/>message channels resume on the direct one
```

---

## Dialling rules

- **Order:** clearnet addresses we remember, then what a lookup finds, **onion addresses last**.
- **Wait for identify** on the relay before dialling the circuit: DCUtR needs our public address, and dialling cold loses that race.
- **After a punch**, the relayed connection is closed: libp2p-stream picks a random connection per stream, so leaving it open would keep spending relay quota.
- Only the side that *received* the relayed connection drives DCUtR and sees `HolePunchFailed` (three attempts, ~12 s).
- **Off Tor:** about once a minute, peers reached only over Tor are dialled on clearnet; on success the Tor connection closes and channels resume (backoff 2 → 30 min).
- **Dial backoff:** a peer that failed to dial waits 5 s, doubling to 5 min; relays 30 s, doubling to 1 h.

---

<!-- _class: divider -->

# Finding peers

PROTOCOL.md, "Discovery"; DESIGN.md, "Mesh"

---

## Peer records travel three ways

```mermaid
flowchart LR
  rec["Peer record<br/>signed envelope<br/>{seq, addrs}"]
  rec --> g["gossipsub /libp2p-rtc/peers/1<br/>on change, every 20 min,<br/>cached 2 h by everyone"]
  rec --> d["Kademlia /libp2p-rtc/kad/1<br/>key /libp2p-rtc/peer/ + id<br/>servers: public nodes only"]
  rec --> h["Hint rtc1.…<br/>base64url, ~500 chars<br/>apps publish it themselves"]
```

<style scoped>img[alt="diagram"] { --dh: 250px; }</style>

- Signed by the peer's key: servers store a record only if the key matches and it's **newer** — nobody can overwrite another node's addresses.
- A **hint** is optional: `open(peer)` alone tries known addresses, then the flooded cache, then the DHT.
- Records name at most 32 addresses (Kademlia's 16 KiB messages); hints one circuit per relay and 4 public addresses.

---

## The mesh and the peer book

Without a mesh, NATed nodes only talk to relays: a star. Instead:

- every node stays connected to **6 mesh peers** (`mesh_peers`), relays included;
- every 30 s it dials up to 3 candidates: **LAN (mDNS) → public → behind relays** (hole punching makes those direct);
- candidates come from records, announcements, the DHT table, the **PeerBook** and **peer exchange** (16 peers per new connection);
- gossipsub keeps mesh connections open and prunes beyond 12, so records flow peer to peer.

The **PeerBook** keeps the last 64 peers that answered identify (8 addresses each, at most 2 per subnet; peer exchange also takes at most 2 per subnet per answer). Apps persist it (`peers.json`), so a restarted node rejoins even when the bootstrap relays are down.

UPnP port mappings make a NATed node directly reachable: a DHT server, and a relay.

---

## Relay discovery

- Relays with a confirmed public address publish a **signed announcement** on `/libp2p-rtc/relays/1` every 60 s and on load changes: addresses, `RelayLimits`, credit terms, `replicate` limits, **load**, optional signed **family**.
- Signed timestamp, **5 min expiry**: a replayed announcement can't keep a dead relay listed.
- With `auto_relay`, the node keeps a **RelayBook** (seeded with `BOOTSTRAP_RELAYS`, persisted as `relays.json`), stays connected to 3 relays and, while it has no public address, **reserves on 2**.
- Failed relays back off 30 s → 1 h (5 min while short of reservations), are forgotten after a day of failing (bootstrap relays never).
- Short of reservations and of relays to try: **ask connected peers** for the announcements they've heard (`relay-exchange/1`).
- No connection to a public address (LAN peers don't count) = offline: nobody is forgotten. Back after > 1 min, every backoff ends and the gap doesn't count.

---

## Choosing relays (`plans/relay-selection.md`)

- **Rank:** not failing → least loaded → most credit left → lowest RTT.
- **Apart** (after I2P): not two reservations, or two relays of a stream, in one IPv4 /16, IPv6 /32, DNS name or operator **family** where others will do. The books take at most 4 relays / 2 peers per group.
- **Load** (after I2P's congestion caps): `moderate` past 80% of a limit, `severe` past 90%: no new reservations, and refusing then doesn't count against it.
- **Scores:** good/bad events (refusals, cut streams, short-changed proof-of-work), 3-day half-life; bad relays demoted, very bad flagged; users can block.
- **Tests:** every ~10 min a directly connected helper dials us through each relay we hold and sends a nonce (`relay-test/1`); two helpers must agree on a failure. Publishers' **canaries** listen through each of their relays.
- The last 50 **choices** (candidates, rank keys, picks, how long they held, bytes/s carried) are in `/admin`, to judge the ranking before changing it.

---

<!-- _class: small -->

## Relay trust (`plans/trust.md`)

1. **Scores:** each node scores relays from what they did to it: reservations refused, replicate streams cut, proof-of-work short-changed (bad); accepted, credited (good). `(good+1)/(good+bad+2)`, 3-day half-life. Below 0.5 **demoted**, below 0.2 over an hour **flagged** (not used). The user can **block** (admin UI, `block_relay`, web `blockRelay`).
2. **Web of trust:** the user, never an app, trusts peers to judge relays (`trust.json`, admin UI with a graph). Signed edges `{truster, trusted, weight}`; a peer counts `weight/100` directly (the user's word beats a friend's; 0 distrusts, kept local), half the product on a second hop, nothing further. The node only **suggests** whom to trust; the user confirms.
3. **Trust exchange** (`trust-exchange/1`): a node shows its edges only to a peer whose request carries that peer's own signed edge to it. Fetched on connect and every 10 min.
4. **Flags** (`relay-flags/1`): signed `scored`/`blocked`/`cleared` opinions, counted only from the trust set. Any **demotes**; weight ≥ 1 **avoids** (unless our own score is clearly good). Two contradicting announcements: flagged for everyone.
---

<!-- _class: divider -->

# Relays and credit

DESIGN.md, "Relays and metering"

---

## Who relays, and how much

Every node relays **while a public IPv4/IPv6 address is confirmed** (AutoNAT, UPnP, or configured). Then every peer can reach it, so every reachable node adds capacity. Until then it refuses reservations and doesn't announce itself.

| `RelayLimits` default | |
|---|---|
| per circuit | 256 MiB, 1 h |
| circuits | 256 total, 16 per peer (both ways) |
| reservations | 128 |
| free allowance per peer | 16 MiB |
| proof-of-work price | 1 byte per hash, ≤ 1 GiB per challenge |
| replicator streams | on (`replicate`), see later |
| onion pipes for browsers | on (`onion`): 16, 2 per peer, 8 Tor dials at once |

libp2p's own defaults (128 KiB, 2 min) only cover hole-punch coordination.

---

## Metering is reciprocity, not payment

- **Ledger:** per peer, bytes it gave us (relayed for us, or bought with proof-of-work) minus bytes we gave it. We relay while `balance + free_allowance > 0`.
- **The relay counts** each side's bytes as it forwards them; past the allowance it refuses new circuits, one allowance further it cuts them. Payers still sign receipts each second, for older relays; relays only check them.
- **Proof-of-work** buys credit when it runs out, at most 2^31 hashes (~2 CPU-min) per relay per hour:

```mermaid
sequenceDiagram
  participant N as Node
  participant R as Relay
  R-->>N: refused (out of credit), or N owes R
  N->>R: ask for a challenge
  R->>N: challenge (hash covers relay id + payer id)
  N->>N: solve (whole debt in one challenge)
  N->>R: proof → credit
```

<style scoped>img[alt="diagram"] { --dh: 250px; }</style>

Bilateral only: a global score is open to Sybils vouching for each other.

---

<!-- _class: divider -->

# Replicator streams

PROTOCOL.md, "Replicator streams"

---

## One upload, many listeners

```mermaid
flowchart LR
  P["Publisher"] -- "CREATE id, DATA…" --> R1["Relay A"]
  P -. "second relay<br/>(relays: 2)" .-> R2["Relay B"]
  R1 -- DATA --> S1["Subscriber"]
  R1 -- DATA --> S2["Subscriber<br/>(browser, wss)"]
  R1 -- DATA --> S3["slow subscriber<br/>(drops oldest)"]
  R2 -. DATA .-> S4["Subscriber"]
  R1 -. "MIRROR<br/>(mirrors: 1)" .-> M["Relay C"]
  M -. DATA .-> S5["Subscriber"]
  T["Ticket rts1.…<br/>id · key · relay addrs"] -. shared by the app .-> S1
```

<style scoped>img[alt="diagram"] { --dh: 250px; } li { font-size: 22px; }</style>

- **End-to-end encrypted** (ChaCha20-Poly1305, key only in the ticket); the relay forwards ciphertext.
- **Live media first:** a full queue drops its *oldest* frames; nobody waits for a slow listener.
- **Failover:** a dead relay is replaced, with a new ticket; subscribers retry the ticket's relays for 60 s.
- **Who listens:** relays tell the publisher each subscriber's PeerId (`JOINED` / `LEFT`).
- **`/2`:** a **header** for each new subscriber; **mirrors** copy relay to relay, past 64 listeners per upload.

---

<!-- _class: small -->

## Replicator wire and limits

`/libp2p-rtc/replicate/1` and `/2`: messages of `u8 kind | u32 len (BE) | payload`, ≤ 64 KiB.

| kind | name | from | payload |
|---|---|---|---|
| 1 | `CREATE` | publisher | 16-byte stream id |
| 2 | `SUBSCRIBE` | subscriber | 16-byte stream id |
| 3 | `OK` | relay | |
| 4 | `ERROR` | relay | `taken`, `full`, `unknown`, `off` |
| 5 | `DATA` | publisher, relay | `u64 seq ‖ u32 epoch` + ciphertext |
| 6 | `END` | relay | the publisher closed its stream |
| 7 | `PAY` | relay | credit low (`u64`: owed); again every 10 s |
| 8, 9 | `JOINED`, `LEFT` | relay | to the publisher: who subscribed, left |
| 10 | `HEADER` | publisher, relay | `/2`: kept, sent to new subscribers first |
| 11 | `MIRROR` | publisher | `/2`: copy stream `id` from another relay |

<style scoped>table { font-size: 14px; } th, td { padding: 2px 8px; }</style>

- The creator owns the id; its `CREATE` within **30 s** of a break takes it back. **60 s** idle ends a stream.
- 256 streams, 4 per publisher, 64 subscribers each; queues of 32 frames / 256 KiB each, **64 MiB in total**.
- Relays charge the publisher for uploads and each subscriber for what it receives.

---

<!-- _class: divider -->

# Channels

`src/channel.rs`; PROTOCOL.md, "Channel wire format"

---

<!-- _class: small -->

## Message channels

A stream per channel, negotiated as `P+rtc/2` (v2) before `P` (v1). Frames `u8 type | u32 len | body`:

| type | body |
|---|---|
| `0` HELLO | 16-byte channel id, `u64` frames read |
| `1` DATA | one message, ≤ 16 MiB |
| `2` ACK | `u64` frames the receiving **app has read** |
| `3` FIN | the sender sends no more |
| `4` RESET | abort |
| `5` SKIP | `u64`: the sender dropped this many here (live) |
| `6` GOAWAY | `u8` restarting: the sender's node is stopping, the channel ends now |
| `7` RESUME | as HELLO, on a new stream for a channel the opener has: never opens one |
| `8` KEEPALIVE | v2: every 5 s; 30 s of silence stalls the channel |

- ACK means *read by the app*: the **window, 16 frames / 4 MiB**, bounds memory on both sides; past it, RESET.
- `raw` framing: the stream's bytes as they are; no resumption, and one cut off is reset.
- `live` (`send_latest`): never waits; while the peer is behind, the **oldest unsent** are dropped and it gets a `gap`.

---

## Resumption

```mermaid
sequenceDiagram
  participant O as Opener
  participant A as Acceptor
  Note over O,A: stream breaks: both keep state 60 s, "stalled"
  O->>A: reconnect, new stream: RESUME {same id, frames its app read}
  A->>O: HELLO {its count}
  Note over O,A: resend frames after the other's count, "resumed"<br/>(copies of what a side holds unread are dropped)
```

<style scoped>img[alt="diagram"] { --dh: 290px; }</style>

Reconnecting tries known addresses, then discovery. Only the opener opens the new stream.

- HELLO counts what the app *read*, like an ACK: resuming never hands the sender credit for unread frames, so a reader holds at most a window however often it resumes.
- RESUME for an unknown id → RESET (ended here, or the peer restarted). v1 nodes from before RESUME drop it unread: the opener falls back to HELLO.
- yamux doesn't wake streams of a connection we closed: a channel stalls when its own connection closes, and probes with a repeated ACK on others' and on a new stream.

---

<!-- _class: divider -->

# Tor, always on

`src/tor.rs`; DESIGN.md, "Tor"

---

## Tor as a transport

Our own libp2p transport on **Arti** (no tor binary). Part of every native build; browsers have none, so relays dial for them (next slide).

- **Dial** `/onion3/…` → Arti stream → same Noise + yamux upgrade as TCP. **Listen:** every node hosts an onion service and publishes its address.
- **Last resort:** onion addresses are dialled after every clearnet address failed. Works with both peers behind symmetric NAT and no relay.
- **Startup doesn't wait for Tor:** the onion address comes from a local key; bootstrapping continues in the background.
- **Per-channel policy** `TorPolicy::{Auto, Never, Only}`: the vendored `libp2p-stream` opens streams on a chosen connection.
- **Onion-only mode:** only the Tor transport exists. Settings that would leak the IP make `Node::start` fail instead of being ignored.

Limits: six hops, high latency; fine for files, poor for live audio. No hole punching over Tor.

---

## Onion relay: browsers reach onion addresses

```mermaid
flowchart LR
  b["browser"] -- "wss · stream<br/>/libp2p-rtc/onion-relay/1" --> r["relay"]
  r -- "Tor (Arti),<br/>its own circuits" --> p["/onion3/… peer<br/>(e.g. onion-only)"]
  b -. "Noise + yamux, end to end" .-> p
```

<style scoped>img[alt="diagram"] { --dh: 150px; } li { font-size: 22px; }</style>

- **Address** `/…/p2p/<relay>/p2p-circuit/onion3/<addr>:<port>/p2p/<peer>`; a browser's `dial` rewrites bare `/onion3` addresses through ≤ 2 relays announcing `onion`.
- **Request:** 35-byte onion address + port; **answer:** one byte (ok, off, no credit, full, unreachable, timeout), then the raw pipe.
- **Onion only, libp2p only:** never clearnet; the first bytes must be multistream-select's header.
- **Billed like a circuit, both ways:** the relay counts what the browser sends and what it pipes back; the browser counts the same.
- The relay learns the browser's IP and the onion address, never the peer's IP.

---

<!-- _class: divider -->

# rtc-node

`src/bin/rtc-node/`; PROTOCOL.md

---

## The client protocol

`ws://127.0.0.1:7700/v3` (also `/v1`, `/v2`). **Text frames:** JSON requests, replies and events. **Binary frames:** `u32 channel id | payload`.

```text
→ {"id":1,"op":"hello","version":3,"app":"Spore","scopes":{"protocols":["/spore/"]}, …}
← {"id":1,"ok":{"regular":{"peerId":"12D3…","hint":"rtc1.…"},"limits":{…},"grant":…}}
→ {"id":2,"op":"register","protocol":"/spore/radio/1"}
→ {"id":3,"op":"open","peer":"12D3B…","protocol":"/spore/radio/1"}
← {"id":3,"ok":{"ch":1}}
← {"ev":"credit","ch":1,"messages":16}
→ [00 00 00 01 | "hi"]
← {"ev":"stalled","ch":1}   ← {"ev":"resumed","ch":1}   // hole punched, now direct
```

- Requests: `hello`, `register`, `open`, `credit`, `close`, `reset`, `publish`, `subscribe`, `set_header`, `status`, `graph`, `get_node_hint`.
- **Flow control:** client → node by credit (16 frames per channel; sending without credit closes the session); node → client by WebSocket backpressure, or with `hello`'s `recvCredit` by credit the client returns as it reads (16 frames; the peer's sends wait for it).
- Dialling, reservations, credit and disconnects aren't requests: the node handles them.

---

## Versions and permissions

| | adds |
|---|---|
| **v1** | the base protocol; access by `--allow-origin` and `--token` |
| **v2** | identities per session: `regular` (Tor as last resort, or off) and an ephemeral **onion-only** node; `tor` policy per channel |
| **v3** | **permissions**: any page or program may connect, the node asks the user |

v3 `hello` carries the app's name and scopes (protocol prefixes, `status`). Without a valid grant it gets a challenge:

- **`ui`:** a page on the node shows app, origin and scopes; approving stores a grant (popup, or redirect with a one-time code in the URL fragment);
- **`fs`:** native programs prove they can read `<state-dir>/auth-cookie` (SAFECOOKIE-style HMAC, node proves first).

Grants are per origin, stored hashed in `grants.json`, listed and revoked in the admin UI.

---

<!-- _class: small -->

## Running a node

- **Config:** every option is a flag and a key in `<state-dir>/config.json`; flags win. `PATCH /admin/config` writes the file and restarts the node in-process (sessions close with `1012`).
- **Admin UI** on the same port (`/`): overview, connection graph, peers, relays, apps (grants), lag probes, settings form built from `GET /admin`'s option list.
- **`GET /admin/flow`:** every channel's window and unread frames, replicator queues, sessions' WebSocket queues (`Node::flow`, web `flow()`): to see buffers stay bounded.
- **State dir:**

| file | contents |
|---|---|
| `identity.key` | the libp2p keypair |
| `ledger.json`, `relays.json`, `peers.json` | credit, known relays, peer book |
| `grants.json`, `auth-cookie` | v3 permissions |
| `tor/`, `nodetrust/` | Arti state and onion key; the CA-signed certificate |
| `probes.jsonl`, `reports.json` | lag probes, unsent reports |

- **Deploy:** release binaries, Docker images (`nightly`, `immutable`, `<commit>`), or the NixOS module `services.libp2p-rtc-relay`.

---

## Self-update and rollback

`src/bin/rtc-node/update.rs`. Release builds only (CI sets `RTC_NODE_ASSET`).

1. **Hourly**, compare our SHA-256 with the nightly release's `SHA256SUMS`.
2. If it differs: download, check the sum, keep the old binary as `.rtc-node.prev`, swap in the new one, write `.rtc-node.trial`.
3. Restart once no channel is open (at most 24 h later), in place (same PID).

```mermaid
flowchart LR
  t{"new binary:<br/>10 min trial"} -->|ran| ok["drop .prev"]
  t -->|"crashed, or started twice<br/>without a clean stop"| rb["restore .prev, restart,<br/>skip that release"]
```

<style scoped>img[alt="diagram"] { --dh: 170px; }</style>

- A crash outside a trial first checks for a newer nightly and restarts into it.
- `rtc-node --version` and the admin page show the commit (`0.1.0+<sha>`).

---

<!-- _class: small -->

## The Android app

`android/`; DESIGN.md "The Android app". Android won't exec a downloaded file, but it loads libraries.

```mermaid
flowchart LR
  r["nightly release<br/>rtc-node-android-&lt;arch&gt;.so.gz"] -->|"hourly, SHA256SUMS,<br/>10 min trial"| s["NodeService<br/>(:node process, foreground)"]
  s -->|"System.load,<br/>NodeLib.run()"| n["rtc-node<br/>(src/bin/rtc-node/jni.rs)"]
  w["MainActivity<br/>WebView: admin UI"] -->|"127.0.0.1:7700,<br/>admin token"| n
  o["other apps<br/>(CONTROL_NODE + user's yes)"] -->|Messenger| c["ControlService"] --> s
```

<style scoped>img[alt="diagram"] { --dh: 200px; }</style>

- **One run per process:** a crash, Restart or an update ends `:node`; `START_STICKY` brings it back fresh.
- **The app updates the library**, not rtc-node (its self-update is off): same check, trial and rollback.
- **DNS:** no `/etc/resolv.conf`, so the app sets `dns-server` from the network and `PATCH`es it on changes.
- **Grants** by package and signing certificate, revocable; boot and app updates restart a wanted node.

---

<!-- _class: divider -->

# Browsers

`web/`, `src/trust.rs`

---

## The node in a browser

The library builds for `wasm32-unknown-unknown`: `@libp2p-rtc/web`.

- A browser has only websockets: it dials `/tls/ws`, can't listen, punch or relay, and is **reached through relay circuits** like a node behind NAT. Onion addresses it reaches through relays' **onion pipes**.
- `src/rt.rs`: spawning and timers on the page's event loop; `src/platform.rs`: DCUtR, AutoNAT, UPnP, mDNS become no-ops.
- Proof-of-work runs in a Web Worker so the page stays responsive.

Browsers need **CA-signed certificates**. Public nodes get one from **nodetrust**:

```mermaid
flowchart LR
  n["public node<br/>1.2.3.4"] -- "proof servers vouch<br/>for its IP" --> i["nodetrust issuer"]
  i -- "cert for<br/>ip4-1-2-3-4.nt.libp2p-nodetrust.dev" --> n
  b["browser"] -- "/dns4/…/tcp/4443/tls/ws" --> n
```

<style scoped>img[alt="diagram"] { --dh: 170px; }</style>

---

<!-- _class: divider -->

# Lag watching

`src/probe.rs`, `collector/`; PROTOCOL.md, "Lag reports"

---

## Measuring the network, anonymously

```mermaid
flowchart LR
  n["node"] -- "every 15 min:<br/>/libp2p-rtc/probe/1<br/>to 2 random peers" --> b["buddies"]
  n -- "hourly report<br/>over its own Tor circuit,<br/>proof-of-work (22 bits)" --> c["collector<br/>(onion service :7701)"]
  c --> d["dashboard<br/>RTT, connect time by path,<br/>hole-punch rate, relay health"]
```

<style scoped>img[alt="diagram"] { --dh: 230px; }</style>

- Measured: connect time, path (`direct`, `relayed`, `punched`, `tor`), RTT median/p90, loss, throughput, or the failure.
- **Never in a report:** peer ids, addresses, onion addresses (relay ids excepted: public infrastructure). Reporter id is random per day and restart; time only to the hour.
- Only the prober reports, so the collector can't pair "who probed whom".

---

<!-- _class: divider -->

# Tests, CI and releases

---

<!-- _class: small -->

## Tests

| suite | covers |
|---|---|
| unit tests in `src/` | framing, records, ledger, tickets, queue limits, update trial |
| `tests/connect.rs` | dialling, relays, hole punching on loopback, channels and resumption |
| `tests/discovery.rs`, `tests/autorelay.rs` | records, DHT, peer exchange, mesh; RelayBook and reservations |
| `tests/metering.rs` | relay counting, credit, cut circuits, proof-of-work |
| `tests/replicate.rs` | fan-out, slow subscribers, tickets, takeover, failover, who subscribes |
| `tests/rtc_node.rs` | rtc-node processes over the client protocol |
| `tests/tor.rs` | onion-only refuses leaking settings; live Tor (`--ignored`) |
| `tests/onion_relay.rs` | onion pipes on loopback (TCP for Tor): channels, billing both ways, refusals |
| `nix/vm-test.nix` (`nix flake check`) | real cone and symmetric NATs, relay quota, a private Tor network (chutney), an onion pipe |
| `nix/chaos.nix` (`nix run .#chaos`, nightly) | the chaos lab: 25 nodes under seeded faults, every message checked (next slide) |
| `web/e2e`, `examples/call/e2e` | Playwright: browsers through a relay; the call app |

Run with `cargo test --workspace`. Don't run `cargo fmt` on the repo.

---

<!-- _class: small -->

## The chaos lab (`plans/chaos-net.md`)

- **One VM, 25 namespaces** (`nix/chaos.nix`): 3 relays, public peers, cone / symmetric / double / UDP-less NATs, Tor-only nodes (chutney), and 4 browsers (Chromium, the web SDK over plain `/ws` to `r<n>.local`).
- **Workload:** `rtc-chaos agent` drives each rtc-node like an app (`nix/chaos/browser/agent.js` in browsers): reliable, live and raw channels, replicator streams with joining and leaving listeners, slow readers with `recvCredit`, session churn. Every message carries uid, seq, time and hash (`chaos/schema.md`).
- **Faults** (`nix/chaos/lab.py`, seeded): netem loss/latency/reorder/corruption, rate caps, MTU and PMTU blackholes, flaps, silent vs refusing blackholes, UDP cut, WAN partitions, outages around the 60 s resume limit, NAT rebinding and IP changes, kill/freeze/restart, frozen or offline tabs, CPU/memory/disk/fd limits, relay quotas, clock skew, a frozen Tor network. Named scenarios in `nix/chaos/scenarios/`.
- **Oracle:** `rtc-chaos check`: exactly-once in-order delivery or an error, liveness after heals, live gaps reported exactly, replicator order and failover, `/admin/flow` within the windows, no leaks, no crashes, a final echo mesh.
- **Report:** one finding per bug (signature: invariant + fault kinds), a chart and the logs around it, the replay command, reproduced 2/2 or flaky, and the smallest fault set (delta debugging) as a ready scenario.

---

## CI and releases

`.github/workflows/build.yml`, on every push to `trunk`:

```mermaid
flowchart LR
  t["test<br/>(cargo test --locked)"] --> z["zigbuild<br/>linux x86_64/aarch64 musl,<br/>windows x86_64, macOS aarch64"]
  z --> n["nightly release<br/>(binaries + SHA256SUMS)"]
  z --> d["docker<br/>ghcr.io/…:nightly, :immutable, :&lt;commit&gt;"]
  t --> a["android<br/>rtc-node-jni .so.gz,<br/>aarch64/x86_64 (NDK)"]
  a --> n
  t --> p["pages<br/>site, PROTOCOL.md, SDK docs, call example"]
  k["apk<br/>(build, unit tests, lint)"]
```

<style scoped>img[alt="diagram"] { --dh: 260px; }</style>

- Nodes update themselves from the nightly release within the hour, relays included: **a broken nightly reaches the whole network**, which is what the 10-minute trial and rollback guard against.
- The nightly is a moving tag; the binary's commit is in `--version` and crash reports.
- **`chaos.yml`**, nightly: the chaos lab (previous slides) with the date as seed; the report is the `chaos-report-<date>` artifact, its findings in the job summary.

---

## Keeping this deck current

- It lives in `docs/slides/design.md` (Marp; diagrams are Mermaid blocks).
- Build: `nix develop .#slides -c docs/slides/build.sh` (HTML + PDF in `docs/slides/out/`), `--png` to check every slide for overflow. Or `nix build .#slides`.
- **Rule (AGENTS.md):** a change that alters anything shown here — a protocol, wire format, limit, default, subsystem, flow, file in the state dir, CI job — updates this deck in the same change as DESIGN.md / PROTOCOL.md, checked against the code.

Where to start reading: `Node::start` in `src/lib.rs`, then `src/channel.rs`, then PROTOCOL.md's *Client protocol*.
