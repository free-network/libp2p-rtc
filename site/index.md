---
title: libp2p-rtc
---

A WebRTC-like peer link on [rust-libp2p](https://github.com/libp2p/rust-libp2p). It offers:

- direct or relayed connections, with NAT hole punching;
- relays metered by signed byte receipts, repaid with proof-of-work;
- reliable message channels;
- Tor, which is always on, with an onion-only privacy mode.

Apps use it in one of two ways:

- **rtc-node.** A standalone node that apps drive over a WebSocket. Each user runs one next to
  their apps.
- **`@libp2p-rtc/web`.** The same node compiled to wasm and run inside the page. It reaches relays
  and peers over secure websockets, and is reached through relay circuits.

The two share one API: open a channel to a peer by its ID, and the node finds the peer and keeps
the channel running.

## Try it

- **[Video call example](examples/call/?node=browser):** the node runs in the page and connects
  to the public relay's secure websocket. Open it in two tabs or on two machines, copy one side's
  ID and hint into the other's *Call someone* box, and press **Call**. Media goes through the
  relay.
- The same app also works with a local rtc-node. Open
  [`examples/call/`](examples/call/) with the node running at `ws://127.0.0.1:7700/v3`, which is
  the default, or pass `?node=…`. The first visit asks the node for permission.

## Documentation

- **[rtc-node protocol](protocol.html):** the WebSocket API. New apps use
  [version 3](protocol.html#version-3): the app sends a `hello` with its name and the scopes it
  needs, and the node's user allows it once, from a popup or a redirect.
- **[Browser SDK API](sdk/):** `@libp2p-rtc/web`. The API reference is generated from its
  TypeScript.
- **[Contributor slides](slides/)** ([PDF](slides/design.pdf)): the protocol and the moving
  parts, subsystem by subsystem, with diagrams.
- **[Lag dashboard](https://libp2p-rtc-lag.mkg20001.net/):** how nodes reach each other across
  the network: round-trip and connect times by path, hole punching, and relay health. Nodes
  report anonymously, over Tor ([what is sent](protocol.html#lag-reports)).

## Get it

- **Browser SDK.** Import it straight from this site:

  ```js
  import { RtcNode } from 'https://free-network.github.io/libp2p-rtc/web/dist/index.js';
  const node = await RtcNode.start();
  ```

  You can also install the package with
  `npm install https://free-network.github.io/libp2p-rtc/libp2p-rtc-web.tgz`.
- **rtc-node:**
  - static binaries for Linux, macOS and Windows, in the
    [nightly release](https://github.com/free-network/libp2p-rtc/releases/tag/nightly);
  - container images: `ghcr.io/free-network/libp2p-rtc:nightly` updates itself, `:immutable`
    doesn't;
  - [Docker Compose examples](https://github.com/free-network/libp2p-rtc/tree/trunk/examples/docker)
    for a relay and for a plain node.
- **Source:** [github.com/free-network/libp2p-rtc](https://github.com/free-network/libp2p-rtc).
  See [DESIGN.md](https://github.com/free-network/libp2p-rtc/blob/trunk/DESIGN.md) for the design
  and the roadmap.
