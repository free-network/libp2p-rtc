# Replicator streams: one upload, many listeners, through a relay

A broadcaster sends a live stream once to a relay. The relay copies it to every subscriber.
Today Spore radio opens one channel per listener, so:
- the broadcaster uploads N copies;
- each listener must reach the broadcaster, by hole punch or circuit.

With a replicator, listeners only need to reach the relay. Browsers already reach relays
directly over wss.

## Goals and non-goals

- **Goal:** the broadcaster's upload stays the same, however many listen.
- **Goal:** live media first. A slow listener loses frames, and never slows the broadcaster or
  the other listeners.
- **Goal:** the relay sees only ciphertext, frame sizes and timing: the same trust as a circuit.
- **Goal:** each side pays its own bytes with the existing receipts and proof-of-work.
- **Non-goal:** reliable delivery or replay of missed frames. Apps that need every message use
  channels.
- **Non-goal (later phase):** trees of relays, where a relay subscribes to another relay, for
  audiences larger than one relay can serve.
- **Non-goal:** listeners passing the stream on to other listeners.

## Phase 1: the relay protocol and the Rust API

**Protocol `/libp2p-rtc/replicate/1`.** Each stream is one role: publish or subscribe.
Everything on it is length-prefixed messages (unsigned varint length).

**Publishing:**
- The publisher opens a stream to a relay and sends `CREATE {id}`. `id` is 16 random bytes chosen
  by the publisher, so the same id works on any relay.
- The relay answers `OK`, or one of:
  - `TAKEN`: another peer owns `id` there;
  - `FULL`: too many streams;
  - `PAY {challenge}`: out of credit (see *Metering*).
- Then the publisher sends `DATA` frames, at most 64 KiB each.
- The relay ties `id` to the publisher's `PeerId`. If the publisher's stream drops, the relay
  keeps the id for a 30 s grace period. In that time, a `CREATE` with the same id from the same
  peer takes over, and subscribers see nothing but a gap.

**Subscribing:**
- The subscriber opens a stream and sends `SUBSCRIBE {id}`. The relay answers `OK`, `UNKNOWN`,
  `FULL` or `PAY`, then forwards `DATA` frames.
- It sends `END` when the publisher closes, or when the grace period runs out.
- The id is the capability to subscribe. The relay keeps no allow-list: without the key (below),
  the frames are noise.

**Frames.** The relay copies `DATA` as opaque bytes. Inside it, the publisher's node puts:
- `seq`: a u64, counting up from 0 for each `publish`;
- `epoch`: a u32 picked at random for each `publish`;
- the ciphertext: ChaCha20-Poly1305 under the stream key, with nonce `seq ‖ epoch` (12 bytes).

The nonce travels in clear and gives 28 bytes of overhead per frame, which is fine for Opus
frames. The random epoch keeps a nonce from repeating if a publisher restarts with the same
ticket. `seq` gaps tell the subscriber how many frames it missed. The crate is
`chacha20poly1305`, already in the lockfile through libp2p.

**Slow subscribers.** Each subscriber gets a queue of 32 frames or 256 KiB, whichever fills
first. When a new frame doesn't fit, the oldest queued frames are dropped. The relay never waits
for a subscriber before reading the publisher's next frame.

**Limits on the relay** (adjustable like the rate limits, in `RelayLimits`):

| limit | default |
|---|---|
| streams per relay | 256 |
| streams per publisher | 4 |
| subscribers per stream | 64 |
| frame size | 64 KiB |
| idle stream, no frames | closed after 60 s |
| publisher grace | 30 s |
| queued bytes, all subscribers together | 64 MiB |
| replication egress, whole relay | `--replicate-rate`, default unlimited |

Without the 64 MiB total, the per-subscriber queues could add up to 4 GiB (256 × 64 × 256 KiB).
When the total is reached, the relay drops the oldest frame of the longest queue.

**Who serves it.** Every relay, by default; `--no-replicate` turns it off. It costs the relay no
more than circuits do: subscribers pay for their own bytes, and only connected peers that
completed a handshake receive anything, so it can't be used to flood a third party.
Relays list the protocol in identify. A publisher uses the relays it already holds reservations
on: it's connected to them and has credit there.

**Metering.** The same ledger and receipts as circuits:
- the publisher is charged for the bytes the relay reads from it;
- each subscriber is charged for the bytes the relay writes to it.

A peer out of credit gets `PAY {challenge}`, mid-stream as well. It pays with proof-of-work
through the existing `buy_credit` path and carries on. Browsers solve in their Web Worker, as
they do now.

**Tickets.** A ticket is what a listener needs: `rts1.` followed by base64 of
`{publisher, id, key, relays: [hint…]}`:
- `key` is 32 random bytes, made by `publish`;
- `relays` holds the hints of the relays the stream is on.

The broadcaster shares the ticket like a hint today: in an invite, the directory or the lobby.

**Rust API:**
- `Node::publish() -> Publication`. A `Publication` has `ticket()`, `send(frame)`, and an
  update stream that yields a new ticket when its relays change.
- `Node::subscribe(ticket) -> Subscription`, a `Stream` of `Frame::Data(bytes)` and
  `Frame::Gap(n)`, ended by the publisher's `END`.

`Subscription` reconnects by itself: if its connection to the relay drops, it subscribes again
and reports the missed frames as a gap.

**Tests (tests/connect.rs style):**
- 1 publisher, 1 relay and 3 subscribers: all three get every frame, in order.
- One subscriber that stops reading gets gaps. The other two still get everything, and the
  publisher is never blocked.
- A wrong key fails to decrypt and surfaces as an error. A second publisher's `CREATE` on the
  same id gets `TAKEN`. After a dropped publisher stream, a re-`CREATE` within the grace period
  resumes.
- Metering: the subscriber's receipts grow with bytes delivered. At zero credit, it gets `PAY`,
  and paying resumes delivery.

## Phase 2: client protocol and the browser SDK

New requests in v3. Both are allowed for any authorized session, like `open`.

| op | params | ok |
|---|---|---|
| `publish` | `purpose?` | `ch`, `ticket` |
| `subscribe` | `ticket`, `purpose?` | `ch` |

- **Publish channel:** a `publish` channel is send-only and uses the usual credit for flow
  control. Its credit comes back as soon as the relay has read the frame.
- **Subscribe channel:** a `subscribe` channel is receive-only, and sending on it is a protocol
  error.
- **New events:**
  - `{"ev":"ticket","ch":3,"ticket":"rts1.…"}`: the stream moved or gained a relay, so publish
    the new ticket;
  - `{"ev":"gap","ch":5,"lost":3}`: frames lost before the next one, for packet-loss
    concealment.
- **Ending:** `close` on a publish channel ends the stream (`END` to subscribers).
  `eof`/`closed` work as for channels.
- **Browser SDK:** `node.publish()` and `node.subscribe(ticket)`, with TypeDoc and an e2e test
  of a browser subscriber to a native publisher through a test relay.

## Phase 3: Spore radio

- **Broadcaster:** publishes once and lists the ticket instead of `lp2p:` invites.
- **Listener:** subscribes with the ticket.
- **Old clients:** Spore keeps the direct channel as a fallback for listeners whose node is too
  old (`unsupported_protocol`).

## Phase 4: failover and two relays

- **Relay loss:** if the relay goes away (stream reset, no grace), the publisher's node runs
  `CREATE` with the same id on another reserved relay and emits `ticket`. Subscribers try the
  other relays in their ticket and wait for a new one from the app.
- **Two relays at once:** `publish({relays: 2})` sends every frame to two relays. Subscribers
  subscribe to one and switch on loss. With `seq`, they could also subscribe to both and drop
  duplicates; that waits until there is need for it.

## Later

- **Relay trees:** one relay subscribes to another for audiences larger than 64 per stream.
  The frame format already allows it: the relay forwards opaque frames.
- **Non-relay replicators:** any node with a direct, confirmed address could replicate.

## Decisions

- Only relays act as replicators. The protocol doesn't depend on that, so another node could
  serve it later.
- The stream id is the subscribe capability, and encryption keeps out anyone without the key.
- Slow subscribers lose the oldest frames, and the loss is reported as `gap`.
- Each side pays its own bytes.
- Defaults: 64 subscribers per stream, 256 streams per relay, adjustable.

## Where the build differs from this plan

- **Metering:** the relay counts replicated bytes itself (`Account::replicated`). It needs no
  receipts, since it sees every byte.
- **`PAY`:** sent once credit drops below a quarter of the free allowance, not at zero, so the
  peer pays before frames drop. A paying node buys 64 MiB at a time.
- **Over the 64 MiB total:** the queue that's being pushed to drops its oldest frames, not the
  longest queue.
- **Relay writes:** a subscriber's backlog goes out in one write. Flushing per frame couldn't
  keep up with bursts.
- **Tickets:** they list relay multiaddrs, not relay hints, since a publisher can't sign a relay's
  hint. The encoding is JSON in base64url.
- **Requests:** `publish` and `subscribe` take no `purpose`. The relay connection is tagged with
  the replicate protocol anyway. `publish` takes `via`, the relays to use.
- **New tickets:** a subscription doesn't take a new ticket while it runs. When the ticket's
  relays are gone for a minute, it closes, and the app subscribes with the newest ticket.
- **Flag:** `--replicate` (bool, default true), like `--is-relay`, instead of `--no-replicate`.
- **Relay choice:** the publisher tries its reserved relays, unless one announced that it doesn't
  replicate, on the address it reaches them at if nothing else names one. Then it tries announced
  and known relays that replicate.
