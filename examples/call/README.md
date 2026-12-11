# Video calls over rtc-node

A browser app for video and audio calls, one to one or in groups, between `rtc-node`s. There's no
WebRTC and no server: each user's browser talks to their own node over its WebSocket
([PROTOCOL.md](../../PROTOCOL.md)), and the nodes carry the call peer to peer: directly, through
relays, with hole punching. Media is VP8 video and Opus audio, encoded in the browser with
WebCodecs.

It's plain HTML and JavaScript with no build step:

| file | |
|---|---|
| `index.html` | the page |
| `call.js` | calls: ringing, joining, the moderator's state, the media mesh |
| `media.js` | camera and microphone → VP8/Opus, and decoding and playback per participant |
| `rtc-node.js` | a small, reusable client for rtc-node's WebSocket protocol (v3: asks for permission once, keeps the token; regular identity without Tor, since live media needs clearnet) |
| `e2e/` | Playwright tests: real nodes, Chromium with a fake camera and microphone |

Browsers: it needs WebCodecs with VP8 and Opus encoding (Chrome and Edge, Firefox 130+). The tests
run Chromium.

## Run it on one machine

With [overmind](https://github.com/DarthSim/overmind) (it's in `nix develop`):

```sh
cd examples/call
overmind start
```

That starts:
- a local relay, which also serves the DHT, so peers find each other by ID without the internet;
- two nodes, Alice (`ws://127.0.0.1:7711/v3`) and Bob (`:7712`);
- a static server for the app on port 8080.

Open two tabs:

- http://127.0.0.1:8080/?node=ws://127.0.0.1:7711/v3&name=Alice
- http://127.0.0.1:8080/?node=ws://127.0.0.1:7712/v3&name=Bob

Copy Bob's ID (top right), paste it into Alice's "Call someone" box and press **Call**. Bob gets a
ring; **Accept** it. Both tabs use the same camera, which is fine for trying it. State, including
the identities, lives in `.dev/call-*` at the repo root.

Without overmind, run the same commands as in the `Procfile` by hand.

## Run it between two machines

Each person runs a node next to their browser and serves the app (or opens it from wherever it's
hosted):

```sh
cargo run --bin rtc-node
python3 -m http.server 8080 -b 127.0.0.1 -d examples/call
```

Then open http://127.0.0.1:8080/ (the node is `ws://127.0.0.1:7700/v3` by default; pass
`?node=…` otherwise). The nodes find each other by peer ID through the public bootstrap relay and
the DHT. Behind NATs they reserve a relay slot on their own, and hole punching upgrades the call
to a direct connection when it can.

- **Hints:** a peer ID alone is enough. Pasting the other side's *hint* as well ("Your hint" on
  their page) skips the lookup and connects faster.
- **Permission:** the first time, the page asks your node for permission (protocol v3): click
  *Allow on rtc-node*, and the node's page in the popup shows the app, the page's origin and the
  `/call/` channels it asks for. The token it gets is kept in the browser, so later visits don't
  ask again; revoke it under *Apps* in the node's admin UI. Without a popup (blocked), the page
  goes to the node and comes back.

## Run it with the node in the browser

With `?node=browser`, the app runs its node in the page with
[`@libp2p-rtc/web`](../../web/README.md) (the same node, compiled to wasm), and needs no rtc-node.
Browsers can't be dialled, so they reach each other through relay circuits, over secure
websockets: the public relay by default, or `?bootstrap=<relay multiaddr>` (repeatable). The
identity is kept in localStorage, one per `?name=`, so two tabs can call each other.

It's hosted at <https://free-network.github.io/libp2p-rtc/examples/call/?node=browser>. To run
it yourself, build the SDK into `web/` (tools in `nix develop .#web`) and serve the repo root:

```sh
cargo build --release --target wasm32-unknown-unknown -p libp2p-rtc-web
wasm-bindgen --target web --out-dir web/pkg target/wasm32-unknown-unknown/release/libp2p_rtc_web.wasm
(cd web && tsc -p .)
python3 -m http.server 8080 -b 127.0.0.1
```

Then open http://127.0.0.1:8080/examples/call/?node=browser&name=Alice and, in another tab,
`…&name=Bob`. Wait until each says connected and has a hint, then call Bob with his ID and hint
(it names his relay circuit; by ID alone, his record has to be found through the DHT first). `?sdk=<url of index.js>` loads the SDK from elsewhere, e.g. `nix build .#web`'s
`result/dist/index.js`.

All media goes through the relay, so it counts against your credit there. The node solves
proof-of-work on the page's main thread when it buys more, which can stutter the video briefly.

## How it works

Every app registers four protocols on its node:

| protocol | from → to | carries |
|---|---|---|
| `/call/incoming` | inviter → invitee | `invite` → `ringing`, then `accepted` / `declined` / `busy` |
| `/call/answer` | participant → moderator | `join`, `update` → `state` (live), `removed`, `ended` |
| `/call/video` | each participant → each other | VP8: a config message, then chunks |
| `/call/audio` | each participant → each other | Opus: a config message, then 20 ms chunks |

1. **Calling.** Alice starts a call, so its ID is her peer ID and she moderates it. She opens
   `/call/incoming` to Bob with `{"type":"invite","call":<Alice's id>,"from":…,"name":…,"hint":…}`.
   Anyone in the call can invite more people; the invite always names the moderator's call.
2. **Answering.** Bob accepts and opens `/call/answer` to the call ID (Alice) with
   `{"type":"join","name":…,"hint":…,"muted":…,"videoOff":…}`. The channel stays open while he's
   in the call; closing it means leaving.
3. **State.** On every change, the moderator sends everyone the full state: `{"type":"state",
   "participants":[{peer, name, hint, muted, videoOff, forceMuted, forceVideoOff}]}`. Participants
   report their own mute and camera with `update`. The moderator can force-mute, force the camera
   off, and remove people; ending the call sends `ended` to everyone.
4. **Media.** Every participant opens its own `/call/video` and `/call/audio` to every other
   participant in the state, so each participant receives one stream per peer. Camera and
   microphone are encoded once and sent on every channel. A channel without credit (its receiver
   is behind) drops frames instead of queueing them; video then waits for the next keyframe.
5. **Forced states** are kept by both ends. The sender stops encoding, and receivers ignore a
   force-muted or force-hidden peer's media even if its app doesn't stop.

Media messages are `0 | JSON config`, or `1` (key) / `2` (delta) `| f64 timestamp µs | data`.

## Tests

The tests start a relay and three user nodes (fresh identities, built with `cargo build`), serve
the app, and drive Chromium tabs with a fake camera and microphone. They check that video and
audio actually decode at every receiver.

```sh
nix develop            # node, and Playwright's browsers (PLAYWRIGHT_BROWSERS_PATH)
cd examples/call
npm ci
npm test
```

`npm run test:in-page` (in `nix develop .#web`, which also builds the SDK) calls between two
browsers with in-page nodes, through a relay on `/ws`.

`@playwright/test` in `package.json` has to match nixpkgs' `playwright-driver`; bump both
together. Without Nix, `npx playwright install chromium` fetches a browser instead.
