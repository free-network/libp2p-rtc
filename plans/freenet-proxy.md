# Freenet through libp2p-rtc: the user's own node, from anywhere

**Status:** plan, meant to ship. Its companion `plans/freenet-browser.md` (a Freenet peer inside
the browser) is a draft.

A user runs a Freenet node at home. With this plan, any of their devices running rtc-node can use
the Freenet apps on that node. Each device's browser opens `http://localhost:7510/v1/contract/web/<key>/`
as if the node were local, and the traffic goes over libp2p-rtc: direct, hole punched or
relayed. Freenet apps can also reach libp2p-rtc from that same origin.

**Decided (2026-12-15):**
- **Who imports:** devices running rtc-node first. Browsers with only the web SDK come later,
  with the browser draft.
- **Who may use an export:** only the owner's paired devices (an allowlist; nobody by default).
- **Apps and libp2p-rtc:** Freenet apps get libp2p-rtc at `/rtc/v3`, with grants per contract.

Checked against freenet-core `e17488719` (`~/freenet-core`):
- **Client API:** `crates/core/src/server/client_api.rs`, `client_api/v1.rs` and `v2.rs`.
- **Shell page and bridge:** `server/path_handlers.rs`: `shell_page`, `SHELL_BRIDGE_JS` and the
  sandbox WebSocket shim.
- **Origin and Host checks:** `client_events/websocket.rs`: `is_localhost_origin`,
  `is_allowed_host`.

## What Freenet's API already does, and what that decides

- **Port and routes.** The node serves its HTTP and WebSocket API on `127.0.0.1:7509`. Apps live
  under `/v1/contract/web/<key>/` and `/v2/…`, with **absolute** asset paths
  (`/v1/contract/web/<key>/assets/app.js`), so a proxy must serve them at the root of an
  origin. rtc-node's own port already uses `/v1`–`/v3` for its client protocol. **So the
  Freenet proxy gets its own port** (default `127.0.0.1:7510`) and doesn't go under a prefix
  on 7700.
- **Isolation is built in.** The node answers an app's URL with a *shell page* that holds the
  auth token and loads the app in a sandboxed iframe (an opaque origin, with a CSP built from
  the `Host` header). A shim in the iframe replaces `WebSocket`, and the shell page opens the
  real WebSocket to its **own origin** on the app's behalf (`SHELL_BRIDGE_JS`). A proxy that
  passes the bytes through unchanged keeps all of that working, and adds nothing to secure.
- **Origin and Host checks.** A WebSocket upgrade passes if its `Origin` is localhost, or if its
  `Host` is on the node's list of allowed hosts. That check is what blocks DNS rebinding. A
  browser on the importing device sends `Origin: http://localhost:7510`, which is a localhost
  origin, so the node accepts it without changes. An attacker's page sends its own origin
  and its own `Host`, and is still refused. **The proxy must pass `Host` and `Origin` through
  as they are**, and must never rewrite them to localhost.

## Shape

```
device (no Freenet)                                    home
browser ──http/ws──▶ rtc-node "importer"  ══libp2p-rtc══▶ rtc-node "exporter" ──tcp──▶ Freenet 127.0.0.1:7509
          localhost:7510   (proxy listener)   stream /libp2p-rtc/freenet-api/1    (raw pipe)
```

- **Exporter** (`freenet-export`, on the home rtc-node): serves `/libp2p-rtc/freenet-api/1`.
  Each stream is one TCP connection to the Freenet API, piped raw both ways. It doesn't parse
  HTTP, so it can't get HTTP wrong.
- **Importer** (`freenet-listen`, on the device): an HTTP listener (axum, as rtc-node already
  uses). It routes:
  - `/rtc/v1`, `/rtc/v2`, `/rtc/v3` to rtc-node's own client protocol handlers, so Freenet apps
    reach libp2p-rtc from the same origin. That's the only origin their CSP and the shell
    bridge allow (see *libp2p-rtc for Freenet apps*).
  - Everything else is passed through as a byte stream: one upstream connection per downstream
    TCP connection, opened lazily on the first request. Upstream is a libp2p stream to the
    exporter, or a TCP connection to a local Freenet node (`freenet-upstream`; the same code,
    for a device that runs Freenet itself).
  - This needs request-level routing for `/rtc/*` only. Simplest correct version: hyper serves
    the connection, and requests under `/rtc/` go to axum. Any other request upgrades or
    forwards through the upstream connection with hyper's client over a custom connector (a
    libp2p stream, or TCP), with upgrades for WebSocket. `Host` and `Origin` are passed through
    unchanged. A crate for the reverse proxy is fine if one handles upgrades over a custom
    connector; otherwise use hyper and hyper-util directly (both already in the tree through
    axum and reqwest).
- **One stream per HTTP connection** (not per request): keep-alive and WebSocket connections
  keep their stream. A stream that breaks closes the browser's connection, and the browser
  retries. Nothing is resumed.

## Access control (the API controls the user's contracts and delegates: keys)

- **Exporter allowlist.** `freenet-peers`: peer ids that may open `/libp2p-rtc/freenet-api/1`.
  The default is none, so exporting does nothing until a device is added. Streams from anyone
  else are reset before any byte reaches Freenet.
- **Pairing.** The admin UI on the exporter shows "Add a device". The device's admin UI shows its
  peer id and a QR code. Pasting or scanning it adds the device to `freenet-peers`. The
  importer's admin UI takes the exporter's peer id (or a hint) as `freenet-via`. A shared pairing
  code would be nicer but can wait.
- **Importer listener:** loopback only (`127.0.0.1:7510`), like `ws-listen`. Freenet's own
  Origin and Host checks keep working through the pipe (see above), so other web pages in the
  browser get no further than they would against a local Freenet node.
- **Over Tor:** the importer dials with the session's Tor policy. Onion pipes and onion-only
  identities work as for any channel.

## libp2p-rtc for Freenet apps (the integration)

A Freenet app runs in a sandboxed iframe whose CSP allows `connect-src` only to the proxy's
origin, and whose `WebSocket` goes through the shell page's bridge to that same origin. With the
importer routing `/rtc/v3` to rtc-node, an app reaches libp2p-rtc at `ws://localhost:7510/rtc/v3`.
The bridge adds `authToken`, which `/rtc/*` ignores.

- **Who's asking.** Version 3 asks the user per `Origin`, but every Freenet app on this proxy
  has the same origin, so grants are **per contract**. The shell page's WebSocket request comes
  from its own page, whose URL path (`/v1/contract/web/<key>/`) the importer sees in `Referer`,
  and the bridge connects on that page's behalf. The importer tags the session with that
  contract key, the user sees "Freenet app <title> (<key>)", and the grant is keyed by
  `freenet:<key>`. A missing or foreign `Referer` gets no Freenet identity and falls back to the
  usual per-origin grant. Check that the bridge's WebSocket carries a `Referer` in every
  browser; if it doesn't, add the key as a query parameter in our shim instead.
- **The web SDK** (`@libp2p-rtc/web`) gets a mode that drives this `/rtc/v3` instead of starting
  a wasm node, so apps don't need to change between "local Freenet + rtc-node" and "proxied".

## Settings (rtc-node, also in `config.json`)

| setting | default | meaning |
|---|---|---|
| `freenet-export` | off | serve `/libp2p-rtc/freenet-api/1` to `freenet-peers` |
| `freenet-api` | `127.0.0.1:7509` | where the exporter (or a local upstream) finds Freenet |
| `freenet-peers` | `[]` | peer ids allowed to use the export |
| `freenet-listen` | off (`127.0.0.1:7510` when on) | the importer's HTTP listener |
| `freenet-via` | none | the exporter's peer id, or `local` to use `freenet-api` directly |

## Billing and limits

- The streams are ordinary libp2p streams: through a relay they're metered as circuit traffic.
  Hole punching usually makes them direct.
- **Exporter limits:** 64 open streams per peer, with an idle timeout of 10 minutes. Freenet's own
  shell bridge caps WebSockets at 32 per page.

## Failure behaviour

- **Exporter unreachable:** the importer answers `502` with a small page ("your Freenet node at
  <peer> isn't reachable: …"), and a WebSocket upgrade fails with the same status.
- **Exporter's Freenet down:** the TCP connect fails and the stream is reset. The importer then
  answers `502`, saying so.
- **Status:** the admin API and UI show the export (allowed peers, open streams) and the import
  (exporter, reachable or not, path: direct, relayed or Tor).

## Tests

- **Unit:** routing (`/rtc/*` versus pass-through), the allowlist, and that `Host` and `Origin`
  pass through untouched.
- **Integration (`tests/freenet_proxy.rs`):** a stand-in Freenet (axum: an HTML page, an asset,
  and a WebSocket echo that also asserts the received `Host` and `Origin`), with two nodes on
  loopback:
  - pages and the WebSocket through exporter and importer;
  - a peer not on the allowlist is refused;
  - exporter down gives `502`;
  - relayed traffic is billed.
- **rtc-node (`tests/rtc_node.rs`):** the settings, and `/rtc/v3` on the proxy port.
- **Real Freenet:** a Playwright e2e test (`web/e2e`) against a local `freenet` node in network
  mode `local`. It opens River (or a test contract's web app) through the proxy and checks that
  the shell page, the iframe and the WebSocket work. Run it in CI if Freenet builds there in
  reasonable time; otherwise run it nightly and say so.

## Docs and deck (same change, per AGENTS.md)

- **PROTOCOL.md:** a *Freenet proxy* section (protocol id, pipe semantics, allowlist, settings,
  `/rtc/*`), the *Configuration* settings and the *State dir* entries.
- **DESIGN.md:** a section on the proxy and why it's on a separate port.
- **The deck:** one slide with the diagram above, and new rows in the settings, protocol and
  test tables.

## Order of work (a commit each)

1. Exporter: protocol, allowlist, pipe to TCP, limits, and tests with the stand-in.
2. Importer: listener, pass-through with upgrades over a libp2p stream or TCP, `502`s, and tests.
3. `/rtc/*` on the proxy port, and app identity for v3 grants.
4. Admin API and UI: pairing, status.
5. Settings, docs, deck, and the Playwright test with real Freenet.

## Not in this plan

- Browsers without rtc-node (only the web SDK) reaching a home node. That needs a service worker
  and a WebSocket shim of our own, and fits with the browser draft.
- Public Freenet gateways for strangers.
