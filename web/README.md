# @libp2p-rtc/web

libp2p-rtc in the browser: a node runs in the page (wasm), reaches relays and peers over secure
websockets, and is reached through relay circuits. The API is the one apps use with rtc-node,
started instead of connected:

```ts
import { RtcNode } from '@libp2p-rtc/web';

const node = await RtcNode.start(); // identity and known peers persist in localStorage
await node.register('/chat/1', (channel) => channel.addEventListener('message', (e) => console.log(e.detail)));
const channel = await node.open(peerId, '/chat/1', { hint });
await channel.write('hello');
```

## API

**`RtcNode`**
- `RtcNode.start({ bootstrap, meshPeers, storage, key, wasm })`: starts the node in the page.
  Its identity, known peers and relays persist in localStorage under `storage`.
- `node.peerId`; `node.hint`, with a `hint` event when it changes.
- `node.register(protocol, onChannel)`: accepts channels peers open on `protocol`.
- `node.open(peer, protocol, { hint })`: opens a channel to `peer`.
- `node.status()`: connections, reservations, traffic and known relays.
- `node.graph()`: the connection graph as an SVG document.
- `node.close()`.
- Events: `hint`, `node` (the node's own events), `close`.

**`RtcChannel`**
- `send(data)`: sends now if there's credit, else drops the message and returns `false`.
- `sendLatest(data)`: never waits. While the peer is behind, the oldest unsent messages are
  dropped (live media), and the peer gets a `gap` event.
- `write(data)`: sends in order once credit allows.
- `close()`, `reset()`, `credit`.
- Events: `message`, `gap` (messages the peer dropped), `eof`, `stalled`, `resumed`, `credit`,
  `closed`.

**Live streams to many listeners** go through a relay, which copies one upload to every
subscriber (PROTOCOL.md, *Replicator streams*):
- `node.publish({ relays, via, mirrors })` gives an `RtcPublication`. `mirrors`: relays that
  copy the stream from the ones we upload to, for more listeners.
  - `ticket`: share it with listeners; a `ticket` event says when it changes.
  - `write(frame)`: sends a frame; `setHeader(header)`: the header new subscribers get first;
    `close()`: ends the stream.
  - `subscribers`, with `subscribed` and `unsubscribed` events (detail: the PeerId).
- `node.subscribe(ticket)` gives an `RtcSubscription`.
  - Events: `message`, `gap` (frames lost), `header`, `eof`, `closed`.
  - `close()`.

**Relays**
- `node.relays()`: the relays the node knows, with how they've treated it (`standing`: good,
  demoted, flagged, avoided, blocked). Browsers have no trust edges, so `avoided` comes only from
  a relay proven to sign contradicting announcements.
- `node.blockRelay(id, blocked)`: blocks or unblocks one, when the user asks to.
- `node.buyCredit(relay, bytes)`: buys relay credit ahead; the node pays its debts by itself.
  Proof-of-work runs in a Web Worker (`dist/pow-worker.js`, next to `index.js`), so the page
  never stalls. Where a worker can't start (a Content Security Policy without
  `worker-src 'self'`, or the SDK loaded from another origin), the node hashes on the page's
  thread in short slices and logs a warning.

**Tor:** browsers have none. The options of rtc-node's protocol v2 are accepted as far as that
goes:
- `start({ regular: { tor: false } })` and `open(peer, protocol, { tor: 'never' | 'auto' })` work;
- `regular: { tor: true }`, `onionOnly: true` and `tor: 'only'` fail with `tor_unavailable`.

Onion addresses are still reachable: `connect` sends them through relays that dial them over Tor
for the browser and pipe the bytes (PROTOCOL.md, *Onion relay*). Noise runs end to end, and the
relay charges it like a relayed connection. The relay sees the browser's IP and the onion address
it dials. A channel opened with `tor: 'never'` doesn't use these pipes.

## Build

`nix build .#web` (`result/` is the package), or by hand:

```sh
cargo build --release --target wasm32-unknown-unknown -p libp2p-rtc-web
wasm-bindgen --target web --out-dir web/pkg target/wasm32-unknown-unknown/release/libp2p_rtc_web.wasm
(cd web && tsc -p .)
```

The wasm-bindgen CLI must be 0.2.108 (nixpkgs' `wasm-bindgen-cli_0_2_108`).
