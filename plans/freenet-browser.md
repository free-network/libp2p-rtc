# Freenet in the browser, over libp2p-rtc

**Status:** draft. These are the questions to answer before building it. Its companion,
`plans/freenet-proxy.md` (using one's own node from anywhere), is the plan that ships first.

**Decided (2026-12-15):** the browser runs a **leaf peer**: its own contracts and delegates, so
its keys stay local, through one or two gateway peers.

**Decided (2026-12-16):**
- **Transport:** the browser runs Freenet's own transport. rtc-nodes forward its UDP packets to
  real Freenet peers (piece 1). This replaces both earlier ideas: a libp2p-rtc `Socket` with
  synthetic addresses, and a bridge into one local Freenet node.
- **Where the code lives:** the forwarder is part of rtc-node, behind a setting. Everything that
  needs freenet-core lives in its own package (see *Where the code lives*).

Goal: the web SDK can start a Freenet peer inside the page. It uses libp2p-rtc to reach
Freenet's network. Its Freenet apps run against that in-page peer.

Checked against freenet-core `a640682a5` (`~/freenet-core`):
- **Transport:** `crates/core/src/transport.rs`: the `Socket` trait;
  `transport/in_memory_socket.rs`; `transport/crypto.rs`, whose keys are X25519.
- **Location:** `ring/location.rs`: `Location::from_address` masks IPv4 to a /24 and IPv6 to a
  /48.
- **Gateways:** `config.rs`: `FREENET_GATEWAYS_INDEX` (`https://freenet.org/keys/gateways.toml`).
- **Contract runtime:** `wasm_runtime/` and `wasm_runtime/engine`.
- **Features:** `Cargo.toml`. The defaults are `redb` and `wasmtime-backend`, and tokio needs
  `rt-multi-thread`, `fs` and `process`.

## The pieces, and what each needs

### 1. Freenet's transport through a forwarder on rtc-node

```
browser (wasm leaf peer)                 rtc-node "forwarder"                 Freenet peers
Freenet transport ══libp2p stream══▶ one public UDP port per browser ──udp──▶ gateways, neighbours
                 /libp2p-rtc/freenet-udp/1
```

The browser speaks Freenet's transport itself. An rtc-node that offers forwarding gives each
attached browser its own UDP port, and moves packets between that port and a libp2p stream to
the browser. Each frame on the stream is length-prefixed: the remote `SocketAddr` (destination
going out, source coming in), then the packet.

- **The forwarder sees only ciphertext.** Freenet's intro packet is encrypted to the remote
  peer's X25519 key, and everything after it to the session key. The forwarder can't read or
  change the traffic, and doesn't care which Freenet version the packets speak.
- **The browser gets a real address.** Its address is the forwarder's IP and the browser's port,
  and whatever arrives there is forwarded to it. So other peers can connect to it, and the rest
  of Freenet needs no change: to them it's an ordinary peer.
- **One location per forwarder.** `Location::from_address` masks the address to a /24 (/48 for
  IPv6) as Sybil protection, so every browser on one forwarder gets the same ring location.
  Fine for leaves. Spreading browsers across forwarders helps. Moving to another forwarder
  changes the browser's address and location.
- **The forwarder is an open UDP relay unless restricted.** It can't tell whether a packet is
  Freenet, since all of it is encrypted. That invites reflection and scanning. Restrictions:
  - send only to gateways (from Freenet's gateway list), to addresses that already sent to this
    port, and to Freenet peers the forwarder has seen;
  - one port per browser, rate limits for packets and new destinations;
  - meter the bytes as relay traffic (the relay credit).
- **A reliable hop.** libp2p's browser transports are all reliable, ordered streams, so
  Freenet's LEDBAT stalls behind lost packets on the browser-to-forwarder hop, and the traffic
  is encrypted twice. Tolerable for a first version. Unreliable datagrams (WebTransport, or QUIC
  datagrams, which libp2p doesn't expose) would fix it later.
- **Upstream:** freenet-core's `Socket` (`bind`, `recv_from`, `send_to`) must be implementable
  from outside the crate. Its `bind(addr)` takes only an address, so a forwarder socket needs
  either a constructor that takes the stream or a process-wide handle. Its `Send` bounds hold
  for wasm too. This is a smaller ask than before: no second socket in a node, no connection
  manager change.

### 2. Discovery: forwarders, not Freenet peers

- **Freenet finds its own peers.** Once the browser reaches a gateway through a forwarder,
  Freenet's join protocol finds its neighbours. libp2p-rtc doesn't need to collect Freenet
  peers or offer "dial by Freenet key": the browser never dials a Freenet peer over libp2p.
- **Forwarders announce themselves.** A forwarding node's signed peer record
  (`/libp2p-rtc/peers/1`, DHT, hints) gets a `freenet-forward` entry: its limits and what it
  charges, the way relays announce their offer. The browser picks one or two, preferring
  different /24s.
- **A peer cache, for two things only:** bootstrapping (gateways known before Freenet's list is
  fetched) and the forwarder's destination policy.

### Where the code lives

- **rtc-node: the forwarder.** A `freenet` module, off by default (`freenet-forward`). It
  needs the swarm: relay metering, the peer-record entry, Tor policy, limits, the admin API
  and UI. A separate process would need its own identity, swarm, NAT mappings and relay
  reservations: a second network stack, which DESIGN.md already argues against. On Android it
  would also mean a second library and foreground service. The proxy in
  `plans/freenet-proxy.md` is part of rtc-node the same way.
- **rtc-node never depends on freenet-core.** The forwarder only moves encrypted packets, so
  rtc-node's build, size and releases stay free of Freenet's protocol churn.
- **Web SDK:** only a generic way to open a stream to a forwarder it discovered. No Freenet code.
- **`@libp2p-rtc/freenet`:** the leaf peer (freenet-core on wasm with the forwarder `Socket`),
  its storage, and the service worker for Freenet apps. It's large and must follow every
  Freenet release (peers refuse incompatible `PROTOC_VERSION`s), so users of the web SDK
  shouldn't download or upgrade it unless they use Freenet.

| setting (rtc-node) | default | meaning |
|---|---|---|
| `freenet-forward` | off | serve `/libp2p-rtc/freenet-udp/1` and announce it |
| `freenet-forward-max` | 16 | browsers attached at once (one UDP port each) |
| `freenet-forward-rate` | open | packets and new destinations per second, per browser |

### 3. freenet-core as wasm32 (the big part)

| needs | in the browser | how |
|---|---|---|
| tokio multi-thread, `fs`, `process` | single-threaded event loop | a runtime abstraction upstream, or a cut-down node |
| `wasmtime` (contract and delegate runtime) | the browser's own `WebAssembly` | a second backend behind `wasm_runtime/engine` |
| `redb` (state, contracts, secrets) | IndexedDB or OPFS | a storage backend; quotas; eviction |
| UDP `Socket` | a stream to a forwarder | piece 1 |
| ring location from IP | the forwarder's address | piece 1; fine for leaves |

Apart from the forwarder side of piece 1, each of these is upstream work in freenet-core.

### 4. What a browser peer should be

- **Full peer:** stores and routes for others. A tab closes at any moment and has little storage,
  so it's a poor ring member. Churn would hurt the network.
- **Leaf peer (chosen):** runs its own contracts and delegates locally, so its keys stay in
  the browser. It subscribes and puts through one or two gateway peers, and stores only what it
  uses. That's most of the value (no install, keys local) at a fraction of the cost.
- **Light client:** no peer at all, just the API of a remote node over libp2p-rtc. This is
  `plans/freenet-proxy.md` minus rtc-node. It needs a service worker for the app pages and our
  own WebSocket shim (a service worker doesn't see WebSockets). The remote node holds the
  delegates, and so the keys. Good as a stepping stone, wrong as the goal.

### 5. Serving Freenet apps in the page

- Freenet's own shell page and sandboxed iframe (`shell_page`, `SHELL_BRIDGE_JS`) give each
  contract's app an opaque origin. The browser SDK should reuse that model, not invent one. A
  service worker under a flag serves `/v1/contract/web/<key>/` from the in-page peer, and the
  shell page's bridge, rather than a real WebSocket, carries the client API to the in-page peer.
- **The flag:** off by default. When on, the host page's origin serves every contract's shell
  page. The opaque iframes isolate the contracts from each other, but not from the host page.

## Questions for later

- Will freenet-core take a pluggable `Socket` and a runtime abstraction upstream? Ask the
  maintainers before writing code.
- How much does LEDBAT over a reliable hop hurt, compared with datagrams? Measure in step 3.
- The forwarder's destination policy: is "gateways, earlier senders, seen peers" enough for
  Freenet's join and NAT traversal, or does a browser need to send to addresses the forwarder
  hasn't seen yet?
- Rate limits and prices for forwarders: same as relaying, or their own?
- Storage quotas: how much state a leaf peer keeps, and what happens on eviction.

## A possible order

1. Ask the freenet-core maintainers about a pluggable `Socket` and the wasm work (piece 3).
2. The forwarder in rtc-node: protocol, a port per browser, destination policy, limits,
   metering, the peer-record entry, settings. Tested with UDP stand-ins for Freenet peers.
3. A native freenet-core node with the forwarder `Socket` (needs step 1's `Socket`), against
   the real network: does it join, and what does the reliable hop cost?
4. Upstream: runtime abstraction, a browser `WebAssembly` engine, IndexedDB storage.
5. `@libp2p-rtc/freenet`: the leaf peer in the page, with the service worker flag for apps.
