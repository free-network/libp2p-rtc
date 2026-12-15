# Onion relay: browsers reach onion addresses through a relay

**Status (2026-12-15): built.** `src/onionrelay.rs`; spec in PROTOCOL.md, *Onion relay*. Where
the build differs from the plan below:
- The request and answer are fixed binary (37 bytes, then 1 byte), not CBOR.
- Billing of the return path uses ledger fields of its own (`piped_for_them` on the relay,
  `piped_for_us` on the client), not the receipt epochs.
- Tests run a real pipe without Tor. `OnionConfig::pipe_to` makes the relay connect over TCP,
  so no `Config` switch was needed. Native nodes include the client transport anyway; they
  just never rewrite addresses. The VM test's relay switches its Tor to the private network
  and pipes to onion-only carol (`rtc-demo send --via-relay`).
- The web SDK passes `tor: 'never'` through, so such a channel stays off pipes.

Browsers have no Tor (DESIGN.md, *Tor*), so today a browser can't reach a peer that only has an
`/onion3` address: rtc-node's onion-only session identities, and nodes whose IP is blocked. Every
native relay already runs Arti. The relay can make the Tor connection for the browser and splice it
to a stream on the browser's existing connection. The browser pays for it the way it pays for a
relay circuit.

## Shape

```
browser ──wss──▶ relay R ──Tor (Arti)──▶ /onion3/<x>:<port>  (peer P)
   └──────────── Noise + yamux, end to end, browser ↔ P ─────────────┘
```

- **Address.** `<R's addr>/p2p/<R>/p2p-circuit/onion3/<x>:<port>/p2p/<P>`: "through R, to this
  onion address". It needs no new multiaddr code (the multiaddr crate can't register one), and the
  relay v2 transport refuses the address, since it wants `/p2p` right after `p2p-circuit`. The
  new transport comes first in the `or_transport` chain, like circuits before websockets today.
- **Protocol** `/libp2p-rtc/onion-relay/1`, one libp2p stream per connection, on the browser's
  connection to R:
  1. Browser → R: `Connect { onion: <35-byte hash>, port }`, length-prefixed CBOR like the other
     request types.
  2. R checks admission (below), dials `TorClient::connect((host, port))` through the node's
     shared `Tor`, and answers `Ok` or `Err(code)`: `NotServed`, `NoCredit`, `TooMany`,
     `Unreachable`, `Timeout`.
  3. After `Ok` the stream is the raw byte pipe. R copies both ways until either side closes or
     the circuit hits its byte or duration limit.
- **Security.** Noise runs from the browser to P across the pipe and checks P's peer id, so R
  sees only ciphertext and can't stand in for P. That's the same trust as a relay v2 circuit.
  R does learn which onion address the browser dials. It can't learn P's IP, and P's anonymity
  holds, because R reaches P over Tor. The browser gets no anonymity, because R sees its IP. The
  docs must say that in plain words.
- **Onion only, never clearnet.** R dials only `/onion3` targets, so it never becomes a clearnet
  exit or an open proxy. Bytes go only to onion services. The first bytes the browser sends must
  be multistream-select's `/multistream/1.0.0\n` header. R checks it before it writes them, so
  the pipe only carries libp2p, not general Tor browsing. That check is cheap but it isn't
  strong. The real bound is credit.

## Relay side (native, `src/onionrelay.rs`)

- `RelayLimits::onion: Option<OnionRelayLimits>` (`#[serde(default)]`, like `replicate`). It holds
  `max_pipes` (16), `max_pipes_per_peer` (2), `max_pending_dials` (8; Tor dials take 5–30 s and
  hold resources) and `dial_timeout` (60 s). Bytes and duration per pipe reuse
  `max_circuit_bytes` and `max_circuit_duration`. `None` means the relay doesn't serve it. The
  limits travel in the signed announcement, so browsers know which relays offer it, and older
  relays announce `None`.
- **Admission** is the same `gate` closure the relay v2 limiters use: refuse while not
  `relaying`, refuse when `!ledger.may_relay_for(peer, terms)`, and refuse past the limits. It
  also refuses in onion-only mode and with `OnionConfig::offline`.
- The handler is an `accept` on `libp2p_stream`, as `replicate.rs` uses. Each pipe is a task
  that does `copy_bidirectional` with a byte counter and a deadline.
- **Load.** Pipes count toward `Load::circuits`, so the 80% and 90% marks and "nearly full gets
  no new users" apply unchanged.
- **Relay-side accounting.** The relay counts the bytes it pipes per peer. Billing uses that
  count (see below), and the admin API can show it.

## Billing: "like a regular relayed connection"

Billing needs no new money path. It needs the client to treat the pipe's connection as a
connection relayed by R:

- When a dial through the onion transport makes a connection, the client records it in
  `Meter::relayed` (connection → R) and in `Meter::route` (P → R), the same as relay v2
  connections are recorded on `ConnectionEstablished` today. Then `Meter::record` counts its
  sent bytes into `sent[R]`. `due_receipts` signs them every second, R applies them with
  `apply_receipt`, the debt shows up in `balance`, and proof-of-work pays it off. All of that is
  unchanged.
- The sender pays, as today. Bytes P sends back over the pipe are P's to pay, but P never talks
  to R in libp2p terms, because R is only a Tor client to P. So the pipe bills the browser for
  **both directions**. R counts the bytes it writes back to the browser and adds them through
  the same `relayed_for_them` epoch entry, as a relay-side count. The browser's receipts already
  cover the bytes it sends. A relay can't charge for what it didn't carry, because it can only
  count bytes it actually wrote. This is the one difference from v2 circuits, and it goes in
  PROTOCOL.md.
- `Meter::carried[R]` already counts both directions, so relay ranking (bytes/s each relay
  carried) and relay choices pick it up for free.

## Browser side (wasm, `src/onionrelay.rs` client half)

- `OnionRelayTransport`: `dial` parses the address, and `libp2p_stream::Control::open_stream(R,
  ONION_RELAY_PROTOCOL)` dials R first if needed. Then it sends `Connect`, waits for `Ok`, and
  returns the stream as the raw connection. The usual Noise + yamux upgrade goes on top. It
  doesn't listen, because browsers can't, and P reaches the browser through its relay circuits
  as before.
- **Dialing a bare `/onion3/...`.** Apps get onion addresses from hints and records, not
  relay-wrapped ones. On wasm, `Node::dial` rewrites each `/onion3` address into the relay form
  through up to 2 relays from the `RelayBook` that announce `onion: Some(..)`. It ranks them with
  `autorelay::rank` (credit, load, RTT, trust), so relay choice and blocking apply. Native nodes
  keep dialling onion addresses themselves.
- The dial timeout stays at the generous 60 s, because onion-service rendezvous is slow. The web
  SDK's `dial` documents that.
- **Web SDK.** No new API. `dial(peer, addrs)` works when `addrs` has only onion addresses.
  `Status` shows the relay of each onion-relayed connection, as it does for circuits.

## rtc-node / protocol

- An onion-only session's hint is now usable by browsers. Nothing changes in rtc-node's client
  protocol.
- PROTOCOL.md gets a new *Onion relay* section with the protocol id, the request and response
  CBOR, the error codes, the multistream check, the limits, the billing of both directions, and
  `RelayLimits.onion` in the announcement format.

## Tests

- **Unit** (`src/onionrelay.rs`): address parse and build, a round trip of the request encoding,
  refusing a non-multistream first write, the byte limit cutting the pipe, and the admission gate
  refusing with no credit.
- **Integration** (`tests/onion_relay.rs`): the client half is plain Rust, so a native test node
  can force it with a test-only `Config` switch. Offline, it covers the refusals
  (`NotServed`, `NoCredit`, `Unreachable` under `OnionConfig::offline`) and checks that receipts
  for pipe bytes reach R's ledger. A live test (`--ignored`) and the NixOS chutney VM test cover
  client → R → onion-only node, with a message channel and the ledger balance after it.
- **e2e** (`web/e2e`): a browser opens a channel to an onion-only rtc-node session through a test
  relay in the chutney VM, if the e2e setup can reach it. Otherwise the native forced-client test
  stands in, and the gap is stated.

## Docs (same change, per AGENTS.md)

- DESIGN.md: *Browsers* ("reach onion addresses through relays that offer it"), *Tor* (replace
  "Browsers (wasm) have no Tor" and add a bullet), *Relays and metering* (the pipe and billing of
  both directions), and the phase list.
- PROTOCOL.md: the section above.
- Deck (`docs/slides/design.md`): one slide with the diagram above and the billing note, plus the
  Tor slide's browser line. Build it with `nix develop .#slides -c docs/slides/build.sh --png`
  and check for overflow.

## Order of work (one commit each)

1. `RelayLimits::onion` in the limits and the announcement (defaults to off at first), plus the
   PROTOCOL.md announcement field.
2. The relay half: protocol, admission, pipe, limits, load, counting, unit tests.
3. The client transport, the native test switch, and the integration tests for refusals and
   receipts.
4. The wasm wiring: the transport in `build_swarm` and the `Node::dial` rewrite. Clippy must
   pass on `wasm32`.
5. Billing of both directions on the relay side, and its test.
6. Turn it on by default (`onion: Some(default)`), the chutney VM test, then the docs and the
   deck.

## Decisions (2026-12-15)

- **Billing the return path:** the browser pays for both directions. R charges what it writes back
  as a relay-side count, because that's bandwidth R actually spends.
- **On by default:** every relay serves pipes (`onion: Some(default)`) with the small limits
  above, in line with Tor being always on.
- **P doesn't know a pipe brought the connection.** It sees an ordinary inbound onion
  connection.
