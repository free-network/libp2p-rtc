# Freenet in the browser, over libp2p-rtc

**Status:** draft. These are the questions to answer before building it. Its companion,
`plans/freenet-proxy.md` (using one's own node from anywhere), is the plan that ships first.

**Decided (2026-12-15):** the browser runs a **leaf peer**: its own contracts and delegates, so
its keys stay local, through one or two gateway peers.

Goal: the web SDK can start a Freenet peer inside the page. It uses libp2p-rtc to discover
Freenet nodes and to connect to them. Its Freenet apps run against that in-page peer.

Checked against freenet-core `e17488719` (`~/freenet-core`):
- **Transport:** `crates/core/src/transport.rs`: the `Socket` trait;
  `transport/in_memory_socket.rs`; `transport/crypto.rs`, whose keys are X25519.
- **Contract runtime:** `wasm_runtime/` and `wasm_runtime/engine`.
- **Features:** `Cargo.toml`. The defaults are `redb` and `wasmtime-backend`, and tokio needs
  `rt-multi-thread`, `fs` and `process`.

## The pieces, and what each needs

### 1. Freenet peers reachable over libp2p-rtc (native first)

freenet-core's transport sends UDP-like packets through a `Socket` trait (`bind`, `recv_from`,
`send_to`), addressed by `SocketAddr`. Simulations already swap UDP for in-memory sockets.

- **A libp2p-rtc `Socket`:** packets as length-prefixed frames on one stream per peer
  (`/libp2p-rtc/freenet-transport/1`). Each libp2p peer maps to a synthetic `SocketAddr`, from
  a hash of its peer id in an address range real peers never use (open: which range).
  Freenet's own encryption and congestion control run on top. That means two layers of
  encryption, and LEDBAT over a reliable stream, which blocks behind lost packets. Unreliable
  QUIC datagrams would suit it better, but libp2p's QUIC transport doesn't expose them
  (DESIGN.md, *Audio*).
- **Upstream:** `Socket` and the connection manager would have to be pluggable from outside the
  crate. A node would also need two sockets, UDP for the Freenet network and libp2p-rtc for
  browsers, or one socket that multiplexes both by address range. This has to be agreed with the
  freenet-core maintainers.
- **Without upstream changes, a bridge:** rtc-node gives each browser peer a local UDP socket and
  forwards its packets to the Freenet node's UDP port. That works, but Freenet then sees every
  browser at `127.0.0.1`. It derives ring locations from IP addresses (`/24` masked), and it
  tells other peers addresses they can't dial. So bridged browsers can only be leaves of the
  bridge node: fine for a first version, wrong in the long run.

### 2. Discovery: Freenet peers in libp2p-rtc's records ("dial by Freenet key")

- No special peer exchange. A node's signed peer record (`/libp2p-rtc/peers/1`, DHT, hints)
  gets a `freenet` entry: its Freenet transport public key and a signature by that key over its
  libp2p peer id. The record itself is signed by the peer id, so each key vouches for the other
  and nobody can claim someone else's Freenet key.
- **Dial by Freenet key:** a DHT record under a key derived from the Freenet public key gives
  the libp2p peer id and addresses. From there it's an ordinary libp2p-rtc dial: direct, hole
  punched, relayed, or through an onion pipe.
- **Gateways:** Freenet nodes that accept browser peers say so in the entry, the way relays
  announce what they offer. Open: what a browser peer may ask of them, and what it costs.
  Probably the relay credit (metering) applies, since they carry the browser's traffic.

### 3. freenet-core as wasm32 (the big part)

| needs | in the browser | how |
|---|---|---|
| tokio multi-thread, `fs`, `process` | single-threaded event loop | a runtime abstraction upstream, or a cut-down node |
| `wasmtime` (contract and delegate runtime) | the browser's own `WebAssembly` | a second backend behind `wasm_runtime/engine` |
| `redb` (state, contracts, secrets) | IndexedDB or OPFS | a storage backend; quotas; eviction |
| UDP `Socket` | libp2p-rtc streams | piece 1 |
| ring location from IP | no stable IP | location from the key, or assigned by the gateway |

Each of these is upstream work in freenet-core. None of it is in libp2p-rtc.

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
- How much does LEDBAT over a reliable stream hurt, compared with datagrams? Is it worth
  patching QUIC datagrams into libp2p first?
- Storage quotas: how much state a leaf peer keeps, and what happens on eviction.
- Who runs gateway peers, and does their credit come from relay metering or from something of
  Freenet's own?

## A possible order

1. Discovery entries in peer records and dialing by Freenet key (only libp2p-rtc).
2. The bridge on rtc-node, with browsers as leaves (no upstream change), to measure.
3. Upstream: pluggable `Socket`, runtime abstraction, a browser `WebAssembly` engine, IndexedDB
   storage.
4. The web SDK starts a leaf peer, with the service worker flag for apps.
