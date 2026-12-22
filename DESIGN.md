# libp2p-rtc design

A peer-to-peer link layer on rust-libp2p that can stand in for WebRTC in apps like spore:
direct encrypted connections between two peers, NAT hole punching, relaying through other
peers with metered bandwidth, message channels, and (later) live audio.

Peers find each other by `PeerId`: every node publishes a signed record of its addresses on a
gossipsub topic and in a Kademlia DHT, and `Node::connect(peer, hint)` resolves and dials it. The
same record, as an opaque *hint* string, is what apps publish in their own directories (spore:
its Freenet directory contract) for a faster first connection. See [PROTOCOL.md](PROTOCOL.md),
"Discovery".

## Why libp2p and not WebRTC or the Freenet transport

- WebRTC needs STUN/TURN servers we don't run, SDP plumbing, and isn't available in every
  webview (WebKitGTK).
- Freenet's transport is internal to the node: it has no relay fallback, no unreliable path,
  an unauthenticated dialler, and pulls in the whole node.
- libp2p ships, as a library, the pieces WebRTC gets from ICE/DTLS/SCTP: authenticated
  encryption (Noise / TLS 1.3), address discovery (identify, AutoNAT), hole punching (DCUtR),
  relaying (Circuit Relay v2), and multiplexed streams (QUIC, yamux).

## Mapping from WebRTC

| WebRTC | libp2p-rtc |
|---|---|
| `RTCPeerConnection` | a libp2p connection to a `PeerId` (QUIC or TCP, possibly relayed) |
| SDP offer/answer | the peer's `PeerId` + multiaddrs, exchanged by the app |
| ICE host / srflx candidates | listen addrs + external addrs confirmed by AutoNAT |
| STUN | `identify` (observed address) + AutoNAT v2 (reachability check) |
| TURN | Circuit Relay v2 on volunteer peers, metered |
| ICE connectivity checks | direct dial; otherwise dial via relay, then DCUtR upgrades to direct |
| DTLS | Noise (TCP) / TLS 1.3 (QUIC); `PeerId` is the public key, so both sides are authenticated |
| `RTCDataChannel` (reliable, ordered) | `Channel`: one stream per channel, length-prefixed messages |
| `bufferedAmount` backpressure | `Channel::send` awaits stream flow control |
| Audio track | phase 3: a dedicated stream per listener; datagrams later (see below) |

## Architecture

```
app ── Node (Clone handle) ──commands──▶ swarm task ──▶ libp2p Swarm
     ◀── Event receiver ◀──────events───┘                 ├ TCP + Noise + yamux
     ◀── IncomingChannels                                  ├ QUIC
                                                           ├ relay client (dial/listen via /p2p-circuit)
                                                           ├ relay server   (while publicly reachable, metered)
                                                           ├ DCUtR          (hole punching)
                                                           ├ identify, AutoNAT v2 client/server
                                                           ├ ping           (RTT; 3 failed in a row close the connection)
                                                           ├ gossipsub      (relay announcements, peer records)
                                                           ├ UPnP, mDNS     (port mappings, LAN peers)
                                                           └ libp2p-stream  (channels)
```

One task owns the `Swarm`; the `Node` handle talks to it over a command channel, so the API is
plain async methods. Channels bypass the task: `libp2p-stream` hands out streams directly.

### Connecting

1. The callee is reachable directly → `dial(peer, addrs)` succeeds on its listen/external addrs.
2. Otherwise the callee holds a **reservation** on a relay (`reserve(relay_addr)`) and publishes
   the returned circuit address `/…/p2p/<relay>/p2p-circuit/p2p/<callee>`.
3. The caller dials that address. `dial` first connects to the relay and waits for `identify`,
   so the caller knows its own public address before DCUtR asks for it; dialling the circuit
   cold loses that race and the punch fails. Once the relayed connection is up, DCUtR on both sides
   exchanges observed addresses over it and dials simultaneously. On success the app gets
   `Event::HolePunched` and the node closes the relayed connections to that peer (libp2p-stream
   picks a random connection per stream, so leaving them open would keep spending relay quota).
   Message channels on the relayed connection resume on the direct one; raw streams close with
   it. Otherwise traffic stays relayed.
   Only the side that *received* the relayed connection drives DCUtR and gets `HolePunchFailed`
   (after three attempts, ~12 s). The dialling side only ever hears of success, so it should
   treat ~15–20 s without `HolePunched` as "staying relayed".

### Relay discovery

Every node subscribes to the gossipsub topic `/libp2p-rtc/relays/1` and forwards what it hears,
so announcements spread across whatever connections exist. A relay with a confirmed external
address publishes every 60 s, and also when a peer subscribes (at most every 10 s, since each
announcement floods the whole network), and when its load changes. An announcement is a
`SignedEnvelope` signed by the relay's key: its dialable addresses, its `RelayLimits` (circuit
size/duration/count, reservations, credit terms), how full it is (`Load`: past 80% or 90% of any
limit, after I2P's congestion caps) and, optionally, its operator's family (a key the operator's
relays share, signing each relay's id, after I2P's router families). The signature is what counts, whoever forwarded the message; the
signed timestamp expires after 5 min, so replaying an old one can't keep a dead relay listed.
Apps get `Event::RelayAnnounced` when a relay is new or changes, and `Status::relays`; picking one
to `reserve` on is up to them, unless they set `Config::auto_relay`. Then the node keeps a
`RelayBook`, seeded with `BOOTSTRAP_RELAYS` and filled from announcements, which apps persist like
the ledger. With it, the node stays connected to 3 relays. While no public IPv4 or IPv6 address is
confirmed, it reserves on the best ones: not failing, then least loaded (nearly full relays get
no new reservations), then most credit left, then lowest RTT; and apart from each other: relays
sharing an IPv4 /16, an IPv6 /32, a DNS name or a family with one it holds come last. The book
takes at most 4 relays per such group from announcements, so one first contact can't fill it
with its own (plans/relay-selection.md).
Knowing too few relays to hold its reservations, it asks connected peers for the announcements
they've heard (`/libp2p-rtc/relay-exchange/1`, checked like those on the topic) instead of
waiting for the next round, and retries failing relays within 5 min.
The node keeps its latest 50 relay choices (candidates with their rank keys, picks, how long
reservations held, and the bytes and bytes/s each relay carried for us since) for the admin API, to judge the ranking before changing it, as
freenet-core records its routing decisions. Failed relays back off exponentially (30 s to 1 h) and are forgotten after failing for a day,
even while still announced (bootstrap relays excepted). Without a connection to a public address (LAN peers
don't count) the node counts itself offline and drops nobody; back online after more than a minute, it retries every relay at
once and leaves the gap out of the clocks. Whenever it owes a connected relay
(the relay carried more for it than it paid), it pays the whole debt off with one proof-of-work challenge (a relay lets one challenge
exceed its per-challenge limit by as much as the payer owes), and also
pays when a relay refuses it. A challenge's hash covers the relay that issued it and the payer,
and nodes only solve challenges issued by the relay they asked, for themselves, so a peer can't
pass a challenge on to have others do its work.

Gossipsub also speaks floodsub, which nodes used before it, and accepts their unsigned messages:
the payloads carry their own signatures. Gossipsub keeps connections to its mesh peers open,
which is what holds the mesh (see *Mesh*) together.

### Mesh

Without it, a node behind NAT talks to its relays and to whoever an app asked for, so the network
is a star around the relays. Instead every node stays directly connected to `Config::mesh_peers`
peers (6, relays included). Every 30 s, and whenever it hears of a new peer, it dials up to 3
candidates: peers on its LAN (mDNS) first, then peers with a public address, then peers behind
relays (hole punching makes those direct). Candidates come from flooded and DHT records, relay
announcements, the DHT routing table, the `PeerBook` and peer exchange: a node asks each peer it
connects to for 16 peers from that peer's book, as their own signed records (`/pex/2`), so a newcomer knows many peers after its first
connection. It takes at most 2 per subnet from an answer, and dials subnets its mesh lacks first. Peers it can't dial, or only reaches
through a relay, wait 30 min. Gossipsub keeps mesh connections open and prunes beyond 12, so
the mesh carries records and announcements peer to peer. Relayed-only mesh links stay up until
the relay's circuit limit ends them.

The `PeerBook` remembers the last 64 peers that answered identify, at most 2 per subnet, with their best 8 addresses.
Apps persist it (`Node::peer_book`, `Config::peers`; rtc-node: `peers.json`), so a restarted
node rejoins through any of them when the bootstrap relays are down.

Reachability helps every part of this: UPnP asks the router for port mappings and confirms the
mapped address, which makes a NATed node directly reachable, a DHT server and a relay.

### Browsers

The library also builds for `wasm32-unknown-unknown` (`web/`, `@libp2p-rtc/web`). A browser has
no sockets but websockets, so its node dials `/tls/ws` (`websocket-websys`), can't listen, punch
holes or relay, and is reached through relay circuits like any node behind NAT. Spawning,
timers and clocks go through `src/rt.rs` (tokio natively, the page's event loop on wasm), and the
native-only behaviours (DCUtR, AutoNAT, UPnP, mDNS) become no-ops (`src/platform.rs`).

Browsers have no Tor, so they reach onion addresses (onion-only peers, peers whose IP is
blocked) through relays that pipe them: see *Onion relay* under *Tor*.

Browsers need peers with CA-signed certificates. Publicly reachable nodes get one from a
nodetrust issuer for a name derived from their IP (`src/trust.rs`) and serve `/tls/ws` with it,
so browsers dial them directly rather than all crowding onto one relay.

### Channels

- Apps register protocols (`Node::accept(protocol)`, `accept_raw`) and open channels on them
  (`open_channel(peer, protocol)`, `open_raw`). Each channel is one libp2p stream, so libp2p
  negotiates the protocol, and a peer that doesn't speak it fails the open with
  `UnsupportedProtocol`.
- **Message channels** are reliable and ordered, with messages up to 16 MiB. For live data a
  sender can use `send_latest` (rtc-node: `framing: "live"`): it never waits, and while the
  peer is behind the oldest unsent messages are dropped, the peer learning how many (a SKIP
  frame, `Frame::Gap`). They resume after
  the connection breaks: the old stream is replaced by a new one, which may be on a different
  connection. That covers the relayed connection closing after hole punching. A driver task per
  channel keeps unacknowledged frames, and ACKs mean "read by the app", so the window (16 messages, 4 MiB)
  bounds memory on both sides, across resumes too (a resuming HELLO counts what the app read). A peer that sends past it is reset. The opener
  resumes with RESUME, which never opens a channel (HELLO with count 0 does, which is what a sender
  that read nothing would resume with): a node that ended the channel or restarted answers RESET.
  The version is negotiated before the first frame: the opener offers `P+rtc/2` before `P`
  (`Control::open_stream_on_any` in `vendor/libp2p-stream`), so it knows whether the peer speaks v2,
  where each side sends KEEPALIVE every 5 s and 30 s of silence on the stream stalls the channel.
  That is what finds a dead stream on a connection that looks alive; noticing connections close
  (below) only finds most of them sooner, and is all v1 has. v2 skips frame types it doesn't
  know, so later frames need no new name.
  The stream is read and written
  on tasks of their own: a write into a connection the peer has closed, unnoticed (as over Tor),
  can hang, and must not keep the driver from taking the peer's resume on a new stream. Through rtc-node "the app" is
  the node's client only if its session uses receive credit (`recvCredit`); otherwise the node
  acknowledges what it has written to the WebSocket, which a browser reads without limit.
  `Node::flow()` (rtc-node: `GET /admin/flow`, web: `flow()`) reports each channel's
  unacknowledged and unread frames and the relay's replicator queues, so tests and operators can
  see the bounds hold. Wire format and resumption: [PROTOCOL.md](PROTOCOL.md).
- **Raw streams** are the stream's bytes as they are, for other libp2p implementations'
  protocols. They don't resume. One cut off before it was closed is reset, so its peer reads an
  error, not a clean end (patched `libp2p-quic` and `yamux`, `vendor/`). The `libp2p-quic` patch
  also closes a connection libp2p drops and makes its streams let go of it: quinn keeps the
  endpoint's UDP socket while any stream handle lives, so a node shut down with streams still
  held kept its port.
- Per-message reliability options from WebRTC (`maxRetransmits`, unordered) are not offered;
  streams on QUIC don't block each other, which covers the reason those options usually exist.
- **App topics** (`Node::topic_subscribe`, `topic_publish`; rtc-node `topic_*`): small messages
  flooded on gossipsub under `/libp2p-rtc/app<topic>`, for queries that must reach many peers
  (freeseek's search). Lossy and unsigned by the node; answers come back on channels. Relays
  carry the topics of peers behind them, metered (see *Relays and metering*, `src/topicrelay.rs`).
- **App signatures** (`Node::sign`, `sign::verify`; rtc-node `sign`, `verify`, v3 `scopes.sign`): the
  node's key signs app data under a domain, behind a fixed prefix so no app can get the node's own
  records signed.
- Spore uses its own protocols through rtc-node: `/spore/p2p/1` for data channels and
  `/spore/radio/1` for radio.

### rtc-node

A standalone node that apps drive over a WebSocket (`src/bin/rtc-node/`): register protocols,
open channels, publish and subscribe to replicator streams. It manages reservations, credit and
its relay list (`relays.json`, seeded with bootstrap relays) on its own. Protocol versions 1–3;
version 3 asks the node's user before an app may use it, and keeps per-origin grants. It has an
admin API and web UI on the same port. Spec: [PROTOCOL.md](PROTOCOL.md).

Release builds update themselves from the rolling `nightly` release: hourly, by SHA-256 against
the release's `SHA256SUMS`, restarting in place once no channel is open. Stopping or restarting, a node first tells every
channel's peer (GOAWAY), so the peer ends the channel at once instead of waiting a minute to
resume it. The replaced binary is
kept for a 10-minute trial; if the new one crashes, or is killed and started again, in that time,
the old one is put back and that release skipped (`src/bin/rtc-node/update.rs`). Docker images
come as `nightly` (self-updating) and `immutable`/`<commit>` (pinned).

### The Android app

`android/` runs rtc-node on Android. An app targeting a current Android may not exec a file it
downloaded, but it may load one as a library. So the same program is also built as a shared
library: the `rtc-node-jni` example (`src/bin/rtc-node/jni.rs`, with `main.rs` and it both
`include!`ing `node.rs`). CI builds it for aarch64 and x86_64 with the NDK, and the nightly release
carries it as `rtc-node-android-<arch>.so.gz`. The app downloads it, checks it against
`SHA256SUMS`, makes it read-only (Android 14+ loads no writable code) and `System.load`s it in its
own `:node` process. The flags come from `RTC_NODE_ARGS`, and the log goes to the file
`RTC_NODE_LOG` names.

- **Restarts end the process.** A loaded library can't be unloaded. A crash, the Restart action
  and an update all end the `:node` process, and the `START_STICKY` foreground service comes back
  in a fresh one. Only a stop the user asked for ends it for good.
- **Updates are done by the app.** rtc-node's own self-update is off there. The app runs the same
  check: hourly against `SHA256SUMS`, restarting once no channel is open, with a 10-minute trial
  and rollback.
- **DNS:** Android has no `/etc/resolv.conf`, so the app writes the network's resolvers into
  `dns-server` and updates them through `PATCH /admin/config` when the network changes.
- **Dashboard:** a WebView on the admin UI, with an admin token the app generates. Without the
  token, any app on the device could use the admin API over loopback.
- **Access for other apps:** another app may start and stop the node only with the
  `CONTROL_NODE` permission and the user's per-app yes. Grants are kept by package name and
  signing certificate, and can be revoked. Requests go over a Messenger service, which names the
  caller's uid. See [android/README.md](android/README.md).

### Relays and metering

Relay v2's defaults are sized for hole-punch coordination only (2 min, 128 KiB per circuit).
`Config::relay` (`RelayLimits::default()` unless changed) sets:

- bytes and duration per circuit, circuits in total and per peer;
- by default (`relay_only_when_reachable`), the node relays only while a **public IPv4 or IPv6
  address or DNS name** of its own is confirmed: by AutoNAT, a UPnP port mapping, or
  `Config::external_addrs` on public hosts. Then every peer can reach it, so every reachable node
  adds relay capacity. `relay_only_when_reachable = false` relays from the start; `relay = None`
  never. Until then it refuses reservations, circuits and credit challenges, and doesn't announce
  itself. `Status::relaying` says which.

That is the enforcement half of "metered". The accounting half is built too (`src/metering.rs`,
protocol `/libp2p-rtc/metering/1`). "Metered" means **reciprocity** (bandwidth for bandwidth),
not payment:

- **The relay counts.** It charges each side of a circuit for the bytes it sends, as it forwards
  them (a hook in `vendor/libp2p-relay`'s circuit copy), and an onion pipe's client for both
  ways. The relay is the one giving credit, so its own count decides: nothing depends on the
  peer reporting honestly or its reports arriving. Past the allowance it refuses new circuits;
  a whole allowance further (`may_keep_relaying`) it cuts the circuit, so a circuit opened with
  credit can't run on far past it, and a payer has time to pay first.
- **Receipts.** Every second, a peer that sent anything through a relay signs `(relay, payer,
  epoch, cumulative bytes)` with its libp2p key and sends it to the relay. Relays from before
  they counted themselves charged by these; relays now only check them. The payer keeps its own
  side of the ledger from them. Cumulative counters make receipts idempotent and replay-safe;
  the epoch is random per run. Signed, they could prove service to third parties (cross-peer
  credit, below); the relay's own count can't.
- **Ledger.** Each node keeps a bilateral credit ledger per peer (`ledger.json` in rtc-node):
  what the peer gave us (bytes it relayed for us, or bought with proof-of-work) minus bytes we
  relayed for it. We relay for a peer while its balance plus the free allowance (16 MiB) is
  positive. Bilateral only: a global score built from published receipts is open to Sybil peers
  vouching for each other.
- **Topic relaying** (`src/topicrelay.rs`, PROTOCOL.md *Topic relaying*): peers behind NAT ask
  their relays to carry their app topics; relays subscribe for them, find the other relays
  carrying a topic as DHT providers and connect to a few, so the topic spans the relays. A relay
  that doesn't use a topic itself charges whoever hands it a message: size times fan-out, in the
  circuit ledger (other relays' messages are free: charged where they entered). Past the
  allowance it answers the peer's next join with `Pay`; a whole allowance further its gossipsub
  ignores the peer until a proof-of-work payment brings it back. Charging happens after gossipsub
  forwards (no per-message validation: manual validation on every node slowed tests that flood
  connections), so a peer gets at most one allowance more than it paid for.
- **Onion pipes** (see *Tor*) cost what a circuit does, and the return path too: the relay
  counts the bytes it pipes back to the peer, and the peer keeps the same count, since the
  onion side can't pay. Both go into the ledger.
- **Proof-of-work.** A peer out of credit buys more by solving a SHA-256 challenge from the relay
  (1 byte per hash by default: CPU is cheap next to bandwidth). The hash covers the relay's and
  the payer's peer ids, so work can't be passed on. A payer solves at most 2^31 hashes (about
  2 CPU-minutes) per relay per hour, so a greedy relay can't keep it busy. See *Relay discovery* for when nodes pay.
- **Cross-peer credit (later, only if needed).** If "I relayed for A, so B should relay for me"
  turns out to matter, gossip receipts and compute a peer's credit as the max-flow from us to
  them over receipt edges (BarterCast-style). Sybils can't mint credit beyond what honest peers
  actually gave them, and there's no global score to capture.
- **Rejected: global reputation from ratings** (EigenTrust, PowerTrust). Ratings are
  unverifiable where receipts are proof; free identities and colluding "power nodes" capture
  the global score; and it needs a DHT of score managers we don't have.
- **Relay choice:** relays where we have credit first, then lowest RTT.
- **Relay trust (`plans/trust.md`).** Built: nodes score relays from their own measurements
  (reservations refused, replicate streams cut, proof-of-work not credited), demote bad ones
  and stop using very bad ones until the evidence fades; users block relays by hand (admin UI,
  `Node::block_relay`, the web SDK's `blockRelay`). Nodes also test their reservations, after
  I2P's tunnel tests: a directly connected peer dials them through the relay and sends a nonce,
  and two such helpers must agree before a failure counts (`src/relaytest.rs`); publishers with
  two or more relays listen to their own stream through each and blame a relay that drops frames
  another delivers. Built too: the user (never an app) trusts
  peers to judge relays: signed trust edges, counted up to 2 hops, shown only to peers that
  prove they trust the node (`src/wot.rs`, the admin UI's web-of-trust graph). The node only
  suggests whom to trust (peers trusted peers trust, peers apps talk to); the user confirms. And signed flags
  about bad relays on a topic, each node counting only those from peers it trusts (a relay signing
  contradicting announcements is flagged for everyone). In the design: The user,
  never an app, can trust peers to judge relays: signed trust edges, counted up to 2 hops. Signed
  flags about bad relays spread on a topic, and each node counts only those from peers it trusts,
  so Sybils move nothing for anyone who doesn't trust them, and there's no global score to
  capture (unlike the rejected ratings below).

### Audio (phase 3)

libp2p's QUIC transport doesn't expose datagrams, so there is no unreliable path.

- First: one stream per listener carrying Opus frames with timestamps; the receiver keeps a
  jitter buffer and drops late frames (spore's PLC conceals them). Separate QUIC streams don't
  block each other, so file transfer can't stall audio; a lost packet still delays the audio
  stream itself (~1 RTT).
- Later: QUIC datagram support in `libp2p-quic` (upstream patch) and a datagram channel type.
- **Replicator streams (built, `src/replicate.rs`):** radio fan-out through relays. The
  publisher uploads once; the relay copies each frame to every subscriber, end-to-end encrypted
  under a key only the stream's ticket carries. A subscriber that can't keep up loses its oldest
  frames, so nobody waits for it. Relays charge publisher and subscribers from the same credit,
  serve it by default, and cap all queues at 64 MiB in total. A stream moves to another relay
  when its relay goes away, and relays tell the publisher who subscribes. A publisher can leave a
  header (codec setup, a keyframe) that relays send each new subscriber first, and ask relays
  to mirror the stream from the one it uploads to, so it reaches more than 64 listeners while
  it uploads once (`/replicate/2`). Subscribers start on a random relay of the ticket's, never themselves (a node can't dial itself).
  Spore's radio uses
  it, falling back to direct channels. Wire format: PROTOCOL.md, *Replicator streams*; design notes: `plans/replicator.md`.

### Tor (phase 6, built, always on)

A libp2p transport of our own on `arti-client` (the Tor Project's Rust client), so the crate
needs no tor binary. The published `libp2p-community-tor` (0.4.1) is dial-only and pinned to
an older libp2p, so it doesn't fit.

Tor is part of every native build and can't be turned off: anonymity shouldn't cost extra.
Browsers (wasm) have no Tor; relays dial onion addresses for them (*Onion relay* below).

- **Dial:** `/onion3/<addr>:<port>` → `TorClient::connect`, giving a byte stream that gets the
  same Noise + yamux upgrade as TCP.
- **Listen:** every node hosts an onion service (`tor-hsservice`) and accepts its streams.
  The onion address is published next to the clearnet and circuit addresses.
- **Startup:** `Node::start` doesn't wait for Tor. The onion address is known at once (it's
  derived from a local key); bootstrapping goes on in the background, retrying, and onion dials
  wait for it. `OnionConfig::tor` shares one running client (`Tor`): Arti locks its state dir, so
  a node restarted in the same process (rtc-node after a config change) reuses it.
  `OnionConfig::offline` is for tests and sandboxes: no Tor network, no onion service.
- **Policy per channel:** `TorPolicy` (`Auto`, `Never`, `Only`) on `connect_with`,
  `open_channel_with`, `accept_with`. Channels open on a connection the policy allows, thanks
  to a vendored `libp2p-stream` that opens a stream on a chosen connection and reports the
  connection of inbound streams (upstream picks one at random). `Only` next to a clearnet
  connection dials a second, Tor, connection. The policy is about the path; anonymity takes
  onion-only mode. rtc-node's protocol v2 exposes it per session and per channel, and gives a
  session an onion-only node of its own (ephemeral peer id and onion address) on request.
- **Order:** last resort: `Node::dial` tries onion addresses only after every clearnet address
  (direct and circuit) failed. It needs no relay quota, and it
  works when both peers are behind symmetric NAT and no relay is reachable.
- **Relays and discovery:** relays may also publish an onion address, so they stay reachable
  when their IP is blocked; signalling lookups can go over Tor too. A circuit through a relay's
  onion address (`/onion3/…/p2p/<relay>/p2p-circuit/p2p/<peer>`) is the relay transport's: the
  Tor transport refuses it, and the relay transport reaches the relay over Tor.
- **Limits:** six hops and high latency, so it's fine for files but poor for live audio. No
  hole punching over Tor (DCUtR needs direct paths, and would expose real IPs anyway).
- **Onion-only privacy mode:** `Config::onion_only(keypair, onion)`. Reachability is the default
  goal, not anonymity; this mode is for anonymity. Only the Tor transport exists (no TCP, QUIC
  or DNS, so nothing can be dialled or resolved outside Tor), and the relay client, relay server,
  DCUtR and AutoNAT are off. `identify` then only ever sees onion addresses. Settings that would
  leak the IP (clearnet listen or external addresses, relaying, DNS) make `Node::start` fail
  instead of being ignored. The app must also publish only the onion address to the directory.
- **Onion relay (`src/onionrelay.rs`):** a browser asks a relay to dial an onion address
  (`/libp2p-rtc/onion-relay/1`, a stream on its connection to the relay). The relay connects
  over Tor, on circuits of their own (`Tor::isolated`), and pipes the bytes. Noise runs from the
  browser to the peer across the pipe, so the relay sees ciphertext and can't stand in for the
  peer. It does learn which onion address the browser dials, and the browser's IP: the peer
  stays anonymous, the browser doesn't. Addresses look like circuits:
  `/…/p2p/<relay>/p2p-circuit/onion3/<addr>:<port>/p2p/<peer>`. A browser's `Node::dial` turns
  each bare `/onion3` address into this form through up to 2 relays that announce
  `RelayLimits::onion` (ranked like reservations, nearly full ones skipped). Relays only dial
  onion addresses, never clearnet, and only pass on a stream that starts with
  multistream-select's header, so a pipe carries libp2p and not any traffic to any onion
  service. Admission is the circuits': relaying, credit, and limits (16 pipes, 2 per peer, 8 Tor
  dials at once, 60 s per dial), with the circuit limits on bytes and duration per pipe. Pipes
  count toward the announced load. Every relay serves them by default (rtc-node:
  `onion-relay`). Billing is a circuit's, both ways: the relay charges the client what it sends,
  and the bytes it pipes back (the peer behind Tor can't pay), which the client counts the same,
  so its debt is paid off like any other.
- **State:** Arti keeps keys and guard state in `OnionConfig::state_dir`; the onion address is
  derived from the stored key, so keep the directory to keep the address. SQLite is bundled
  (`static-sqlite`) so Windows and macOS need no system library.
- **Tests:** `tests/onion_relay.rs` runs pipes on loopback, the relay "dialling the onion
  address" over TCP instead (`OnionConfig::pipe_to`): channels, billing both ways, refusals.
  `tests/tor.rs` checks onion-only refuses leaking settings offline; a live test
  (`--ignored`, needs the Tor network) connects two onion-only nodes and exchanges messages.
  The other tests run Tor offline. The NixOS VM test runs a private Tor network (chutney) and
  covers the Tor fallback, onion-only mode and a peer without Tor reaching an onion-only one
  through the relay's pipe.
- **Risk:** Arti's onion-service hosting is younger than C tor's.

## Phases

1. **Core (built).** Node, direct + relayed dialling, reservations, DCUtR, AutoNAT,
   channels, relay limits. Tested on loopback and in a NixOS VM test over real cone and
   symmetric NATs (`nix/vm-test.nix`): direct, hole punch, relay fallback, relay quota.
2. **Spore backend (built).** Spore drives an rtc-node (its own, or a local one) over protocol
   v3, on its own protocols.
3. **Audio (built)** over streams as above, and radio over replicator streams.
4. **Metering (built)**: relay-side counting, receipts, ledger, proof-of-work, relay selection by credit and RTT.
5. **Datagrams** upstream.
6. **Tor (built, always on)** on `arti-client`, with onion-only mode; every node, relays
   included, publishes an onion address, and relays pipe onion connections for browsers.
   Open: signalling over Tor.
7. **Lag watching (built).** Nodes probe random peers (`src/probe.rs`) and report the results
   anonymously, over Tor, to the lag collector (`collector/`), which shows network-wide figures:
   RTT and connect time by path, hole punching, relay health. Design and privacy:
   `plans/lag-watching.md`; wire format: PROTOCOL.md, *Lag reports*.
8. **Relay trust (built).** Local relay scores and manual blocks, user-set trust edges, and
   flags shared and counted by trust: `plans/trust.md`.
9. **Chaos lab (built).** 21 rtc-nodes and 4 browser nodes in network namespaces of one VM
   (`nix/chaos.nix`), behind cone, symmetric, double, UDP-less and Tor-only NATs, keep channels,
   raw streams and replicator streams busy (`rtc-chaos agent`, `chaos/`) under a seeded schedule
   of network, process, browser and resource faults (`nix/chaos/lab.py`). An oracle
   (`rtc-chaos check`) checks every message, flow counter (`/admin/flow`) and crash, and writes a
   report with one finding per bug, its replay command and the smallest fault set that still
   triggers it. Nightly in CI (`chaos.yml`), as soaks (`nix/chaos/soak.sh`), and short in
   `nix flake check` (`chaos-smoke`). Design: `plans/chaos-net.md`.

## Risks and open questions

- rust-libp2p breaks APIs between releases; `libp2p-stream` is still alpha.
- Relays carry most traffic when hole punching fails (published DCUtR measurements put success
  around 70%), so relay supply decides whether this works.
- A second network stack next to the Freenet node: separate port and NAT mappings, separate
  identity unless the libp2p key is bound to the spore identity in the directory contract.
- Browsers join over secure websockets only, so they depend on nodes with nodetrust
  certificates and on relays: two browsers always talk through a relay circuit.
- Decided: "metered" is reciprocity, not payment (no payment channels in phase 4).
