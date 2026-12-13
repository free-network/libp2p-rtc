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

`RtcNode.start({ bootstrap, meshPeers, storage, key, wasm })`; `node.peerId`, `node.hint`
(event `hint`), `node.status()`, `node.graph()` (an SVG), `node.buyCredit(relay, bytes)`,
`node.close()`, and node events as `node` events.

Live streams to many listeners go through a relay, which copies one upload to every subscriber
(PROTOCOL.md, *Replicator streams*):
- `node.publish({ relays, via, mirrors })` (`mirrors`: relays that copy the stream from the
  ones we upload to, for more listeners) gives an `RtcPublication`: share its `ticket` (event `ticket`
  when it changes), send frames with `write`, set the header new subscribers get first with
  `setHeader`, end the stream with `close`. Events `subscribed`
  and `unsubscribed` (detail: the PeerId) and the `subscribers` set say who listens.
- `node.subscribe(ticket)` gives an `RtcSubscription`, with events `message`, `gap` (frames
  lost), `header`, `eof` and `closed`, and `close()`.

Relay credit is bought with proof-of-work, in a Web Worker (`dist/pow-worker.js`, next to
`index.js`), so the page never stalls while it's paid. Where a worker can't start, for example
under a Content Security Policy without `worker-src 'self'`, or with the SDK loaded from another
origin, the node hashes on the page's thread in short slices and logs a warning. Channels: `send` (drops the new message without credit), `sendLatest` (never waits: drops the
oldest unsent while the peer is behind, for live media), `write`, `close`, `reset`, `credit`,
events `message`, `gap` (messages the peer dropped), `eof`, `stalled`, `resumed`, `credit`, `closed`.

Browsers have no Tor. The options of rtc-node's protocol v2 are accepted as far as that goes:
`start({ regular: { tor: false } })` and `open(peer, protocol, { tor: 'never' | 'auto' })` work;
`regular: { tor: true }`, `onionOnly: true` and `tor: 'only'` fail with `tor_unavailable`.

Build: `nix build .#web` (`result/` is the package), or by hand:

```sh
cargo build --release --target wasm32-unknown-unknown -p libp2p-rtc-web
wasm-bindgen --target web --out-dir web/pkg target/wasm32-unknown-unknown/release/libp2p_rtc_web.wasm
(cd web && tsc -p .)
```

The wasm-bindgen CLI must be 0.2.108 (nixpkgs' `wasm-bindgen-cli_0_2_108`).
