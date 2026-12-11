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
(event `hint`), `node.status()`, `node.graph()` (an SVG), `node.close()`, and node events as
`node` events. Channels: `send` (drops without credit), `write`, `close`, `reset`, `credit`,
events `message`, `eof`, `stalled`, `resumed`, `credit`, `closed`.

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
