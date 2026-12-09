# rtc-node protocol, v1

`rtc-node` is a standalone libp2p-rtc node that applications drive over a WebSocket. Apps register
libp2p protocols and open channels on them. The node handles everything else: relays,
reservations, credit, hole punching, and reconnecting so that channels keep running.

There are two layers:

- **Client protocol**: app ↔ `rtc-node`, over a WebSocket.
- **Channel wire format**: `rtc-node` ↔ peer, inside each libp2p stream.

## Model

- **Node**: one process with one identity, so one `PeerId`. State lives in `--state-dir`.
- **Session**: one WebSocket connection. A node serves any number of sessions.
- **Protocol**: a libp2p protocol name such as `/spore/radio/1`. A session registers it, and inbound
  streams for that protocol go to that session. One session per protocol; a second registration
  fails with `protocol_taken`. Protocols are negotiated by libp2p, so if the peer doesn't speak
  one, `open` fails with `unsupported_protocol`.
- **Channel**: one logical, reliable, ordered, bidirectional pipe on a protocol. Its id is a `u32`
  assigned by the node and unique within the session, for inbound and outbound channels alike.
  The `framing` setting picks one of two kinds:
  - `messages` (default): messages up to 16 MiB. The channel survives connection loss, hole
    punching and relay changes (see *Resumption*). Only libp2p-rtc peers speak this framing.
  - `raw`: the libp2p stream's bytes as they are, for talking to other libp2p implementations'
    protocols. It dies with its connection.
- **Lifetime**: protocols and channels belong to their session. When the WebSocket closes, the
  session's protocols are unregistered and its channels reset. `unregister` stops new inbound
  channels but leaves open ones running.

## Client protocol

`ws://127.0.0.1:7700/v1`, subprotocol `libp2p-rtc.v1`.

- **Text frames** carry control messages as JSON objects.
- **Binary frames** carry data: `u32 big-endian channel id | payload`. In `messages` framing one
  frame is one message. In `raw` framing it's an arbitrary chunk of bytes.

### Access

- `--listen` binds to loopback by default.
- `--token T`: when set, clients must send `Authorization: Bearer T` or `?token=T`.
- `--allow-origin O` (repeatable): browser `Origin`s allowed to connect. A request that carries
  an `Origin` header not on this list is refused, so a web page can't drive the node through
  `ws://localhost`. Native clients send no `Origin` header.

### Requests

Every request carries a client-chosen `id` and gets exactly one reply: `{"id":…,"ok":{…}}` or
`{"id":…,"err":{"code":"…","message":"…"}}`. Requests may be pipelined, and replies can come
back in any order. `hello` must be the first request; anything sent before it is a
`bad_request`, and the session is closed.

| op | params | ok |
|---|---|---|
| `hello` | `version: 1` | `peerId`, `addrs[]`, `limits: {maxMessage, window}` |
| `register` | `protocol`, `framing?` | `{}` |
| `unregister` | `protocol` | `{}` |
| `dial` | `peer`, `addrs[]` | `{}` once connected |
| `open` | `peer`, `protocol`, `framing?`, `kind?`, `addrs?[]` | `ch` |
| `close` | `ch` | `{}`: half-close, we send nothing more |
| `reset` | `ch` | `{}`: abort both directions |
| `status` | | the node's `Status` (connections, reservations, traffic, relays) |

- `framing` is `"messages"` (default) or `"raw"`. On `register` it applies to inbound channels.
- `kind` is reserved. The only accepted value is `"stream"` (the default); any other value fails
  with `unsupported_kind`. Unreliable datagrams would need datagram support in `libp2p-quic`
  (0.14 turns it off) and would work only on direct QUIC connections.
- `open` with `addrs` dials first if `peer` isn't connected; without them it needs a connection.
- `dial` and `open` remember the addresses they were given, for redialling.

Relay reservations, credit purchases, disconnecting and external addresses aren't requests: the
node handles them (see *Node behaviour*).

### Events

The node sends events without an `id`. A channel's `credit` events start only after the `open`
reply, or after its `incoming` event for inbound channels.

```jsonc
{"ev":"incoming","ch":9,"peer":"12D3…","protocol":"/spore/radio/1","framing":"messages"}
{"ev":"credit","ch":9,"messages":16}  // you may send 16 more frames on ch 9
{"ev":"eof","ch":9}                   // the peer half-closed: no more data will arrive
{"ev":"stalled","ch":9}               // connection lost; the node is reconnecting
{"ev":"resumed","ch":9}               // reconnected; nothing was lost
{"ev":"closed","ch":9,"error":null}   // finished: id is free. error: null or {code, message}
{"ev":"addresses","addrs":["…"]}      // our dialable addrs changed: publish these to discovery
{"ev":"node","event":{"type":"connected","peer":"…","relayed":true,"addr":"…"}}
```

`node` events are the library's `Event`s (connected, disconnected, hole punched, reserved,
reachability, relay announced) and go to every session. They're informational: an app doesn't
have to act on them.

### Flow control

- **Client → node: credit.** Each channel starts with `window` frames of credit (16), and the
  node returns credit as the peer acknowledges frames. Sending a frame without credit is a
  protocol error, and the node closes the session. Because credit comes back only after the
  peer's acknowledgement, the resumption buffer never holds more than `window` messages.
- **Node → client: no credit.** The node writes as fast as the client reads. A slow client stalls
  the WebSocket, the node stops reading streams, and libp2p's flow control pushes back on the
  peers.

### Errors

`bad_request`, `protocol_taken`, `not_registered`, `unknown_channel`, `not_connected`,
`unsupported_protocol`, `unsupported_kind`, `dial_failed`, `message_too_large`, `no_credit`,
`resume_timeout`, `reset`, `shutdown`.

## Channel wire format

### `raw`

The libp2p stream's bytes, unchanged. Half-close is the stream's half-close.

### `messages`

The stream carries frames of the form `u8 type | u32 BE length | body`:

| type | body |
|---|---|
| `0` HELLO | `[u8; 16] channel id | u64 BE frames received` |
| `1` DATA | one message, at most 16 MiB |
| `2` ACK | `u64 BE` count of frames the receiving app has read |
| `3` FIN | empty: the sender sends no more DATA on this channel |
| `4` RESET | empty: abort the channel |

- Both sides send HELLO first. The opener picks a random channel id and starts its count at 0.
  An acceptor answers RESET if the protocol isn't accepted any more.
- DATA and FIN frames are numbered implicitly per direction from 0. FIN counts as a frame. The
  numbering continues across streams.
- The sender keeps every DATA and FIN frame until it's acknowledged, and has at most `window`
  unacknowledged DATA frames.
- The receiver acknowledges frames once its app has *read* them, not on arrival. That way the
  sender's window also bounds what waits unread at the receiver. It sends ACK at least every
  `window / 2` frames, and as soon as its app has read everything that arrived.
- The channel ends cleanly once both sides have sent FIN and had it acknowledged, and have
  acknowledged the other's FIN. Each side then closes its half of the stream.
- Like TCP, DATA that arrives after the app dropped its reader is answered with RESET.

### Resumption

When the stream breaks (connection lost, or the relayed connection is closed after hole
punching), both sides keep the channel state for 60 s and tell their sessions `stalled`.

1. Each side redials the other if it has addresses for it: those given to `dial`/`open`.
2. Only the side that originally opened the channel opens a new stream. Its HELLO carries the same
   channel id and its count of frames received.
3. The acceptor matches the id (and the peer), replies with its own HELLO, and both sides resend
   every frame after the other's count. Sessions are told `resumed`.
4. A HELLO with an unknown id and a non-zero count is answered with RESET, and the channel closes
   with `reset`. This happens when the peer restarted or the channel already ended there.
5. After 60 s without resuming, the channel closes with `resume_timeout`.

yamux doesn't wake the streams of a connection the local node closed itself, which is what
happens to the relayed connection after a hole punch. So whenever a connection to a peer closes,
each channel to that peer writes a repeated ACK. On a dead stream that write fails, and the
channel stalls right away.

## Node behaviour

The node makes the reachability decisions itself:

- **Reservations.** While no external address is confirmed (AutoNAT says unreachable, or nothing
  is known yet), the node holds reservations on 2 relays. It prefers relays where we have credit,
  then the lowest RTT. A lost reservation is replaced. The resulting circuit addresses appear in
  `addresses`.
- **Credit.** When a relay refuses us, or our balance with it runs low, the node buys credit with
  proof-of-work. There's no budget limit yet.
- **Connections** close on the idle timeout. Apps don't disconnect peers.
- **Hole punching.** When DCUtR succeeds, the relayed connection is closed, and its channels
  resume on the direct one.
- **Relay list.** `relays.json` in the state dir starts from the built-in bootstrap relays and
  grows from relay announcements. At startup the node connects to a few of them, which is also
  how it joins the announcement topic. A relay that hasn't announced or been reachable for 7
  days is dropped; built-in relays are never dropped.
- **Discovery** stays with the app: it publishes what `addresses` reports wherever its peers look
  (spore: the Freenet directory contract).

Bootstrap relays:

```
/ip4/65.21.82.174/udp/4001/quic-v1/p2p/12D3KooWSmjaPQihdewZJfqxdDP2GMBmgSZrWw3SVwX2yKdy7USt
```

## State dir

| file | contents |
|---|---|
| `key` | protobuf-encoded libp2p keypair |
| `ledger.json` | credit balances (`Ledger`), saved on change and on shutdown |
| `relays.json` | known relays: addrs, limits, last seen, last reachable |
| `tor/` | Arti state, with `--features tor` |

## Example

```
→ {"id":1,"op":"hello","version":1}
← {"id":1,"ok":{"peerId":"12D3A…","addrs":[…],"limits":{"maxMessage":16777216,"window":16}}}
→ {"id":2,"op":"register","protocol":"/spore/radio/1"}
← {"id":2,"ok":{}}
→ {"id":3,"op":"open","peer":"12D3B…","protocol":"/spore/radio/1","addrs":["/ip4/…/p2p-circuit/p2p/12D3B…"]}
← {"id":3,"ok":{"ch":1}}
← {"ev":"credit","ch":1,"messages":16}
→ [00 00 00 01 | "hi"]
← [00 00 00 01 | "hello back"]
← {"ev":"stalled","ch":1}    // hole punch succeeded, relayed connection closed
← {"ev":"resumed","ch":1}    // now direct
→ {"id":4,"op":"close","ch":1}
← {"id":4,"ok":{}}
← {"ev":"eof","ch":1}
← {"ev":"closed","ch":1,"error":null}
```
