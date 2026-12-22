# rtc-node protocol, v1 to v3

`rtc-node` is a standalone libp2p-rtc node that applications drive over a WebSocket. Apps register
libp2p protocols and open channels on them to peers named by their id. The node handles
everything else: finding peers, dialling, relays, reservations, credit, hole punching, and
reconnecting so that channels keep running.

There are two layers:

- **Client protocol**: app ↔ `rtc-node`, over a WebSocket.
- **Channel wire format**: `rtc-node` ↔ peer, inside each libp2p stream.

## Model

- **Node**: one process with one identity, so one `PeerId`. State lives in `--state-dir`.
- **Hint**: an opaque string (`rtc1.…`) describing how to reach a node: its addresses, signed by
  its key, with a version prefix. An app gets its node's hint with `get_node_hint` and publishes
  it wherever its peers look (spore: the directory contract). Peers pass it to `open`. A hint
  is optional: without one, the node finds the peer by id (see *Discovery*).
- **Session**: one WebSocket connection. A node serves any number of sessions.
- **Protocol**: a libp2p protocol name such as `/spore/radio/1`. A session registers it, and inbound
  streams for that protocol go to that session. One session per protocol; a second registration
  fails with `protocol_taken`. Protocols are negotiated by libp2p, so if the peer doesn't speak
  one, `open` fails with `unsupported_protocol`.
- **Channel**: one logical, reliable, ordered, bidirectional pipe on a protocol. Its id is a `u32`
  assigned by the node and unique within the session, for inbound and outbound channels alike.
  The `framing` setting picks one of three kinds:
  - `messages` (default): messages up to 16 MiB. The channel survives connection loss, hole
    punching and relay changes (see *Resumption*). Only libp2p-rtc peers speak this framing.
  - `live`: `messages`, except that our sends never wait, for live audio and video. While the
    peer is behind (the window is full), they wait in a queue of at most `window` messages and
    `windowBytes`, and the oldest are dropped to make room; the peer gets a `gap` event for
    them. The setting is about our sends only: the peer may use either.
  - `raw`: the libp2p stream's bytes as they are, for talking to other libp2p implementations'
    protocols. It dies with its connection.
- **Lifetime**: protocols and channels belong to their session. When the WebSocket closes, the
  session's protocols are unregistered and its channels reset. `unregister` stops new inbound
  channels but leaves open ones running.

## Client protocol

`ws://127.0.0.1:7700/v1`, subprotocol `libp2p-rtc.v1`; `/v2` with `libp2p-rtc.v2`; `/v3` with
`libp2p-rtc.v3`. Version 2 adds identities and Tor choices (see *Version 2*), version 3 adds
permissions on top (see *Version 3*); everything else is the same in all three.

- **Text frames** carry control messages as JSON objects.
- **Binary frames** carry data: `u32 big-endian channel id | payload`. In `messages` framing one
  frame is one message. In `raw` framing it's an arbitrary chunk of bytes.

### Access

- `--ws-listen` is loopback (`127.0.0.1:7700`) by default.
- `--token T`: when set, clients must send `Authorization: Bearer T` or `?token=T`.
- `--allow-origin O` (repeatable): browser `Origin`s allowed to connect. A request that carries
  an `Origin` header not on this list is refused, so a web page can't drive the node through
  `ws://localhost`. Native clients send no `Origin` header.
- `/v3` doesn't use this list or `--token` to let clients in: it asks the user instead (see
  *Version 3*).

### Requests

Every request carries a client-chosen `id` and gets exactly one reply: `{"id":…,"ok":{…}}` or
`{"id":…,"err":{"code":"…","message":"…"}}`. Requests may be pipelined, and replies can come
back in any order. `hello` must be the first request; anything sent before it is a
`bad_request`, and the session is closed.

| op | params | ok |
|---|---|---|
| `hello` | `version: 1`, `recvCredit?` | `peerId`, `hint`, `limits: {maxMessage, window, windowBytes, recvCredit?}` |
| `get_node_hint` | | `hint` |
| `register` | `protocol`, `framing?`, `purpose?` | `{}` |
| `unregister` | `protocol` | `{}` |
| `open` | `peer`, `protocol`, `hint?`, `framing?`, `kind?`, `purpose?` | `ch` |
| `publish` | `relays?`, `via?`, `mirrors?` | `ch`, `ticket`: a live stream, send-only (see *Replicator streams*) |
| `subscribe` | `ticket` | `ch`: a live stream, receive-only |
| `set_header` | `ch`, `header` (base64) | `{}`: the publication's header (see *Replicator streams*) |
| `credit` | `ch`, `messages` | `{}`: we've read this many frames of `ch` and take as many more (`recvCredit` sessions, see *Flow control*) |
| `close` | `ch` | `{}`: half-close, we send nothing more |
| `reset` | `ch` | `{}`: abort both directions |
| `topic_subscribe` | `topic` | `{}`: `topic` events for the app topic `topic` from now on (again: no-op) |
| `topic_unsubscribe` | `topic` | `{}` |
| `topic_publish` | `topic`, `data` (base64), `as?` | `{}`: floods `data` to the topic's subscribers (see *App topics*) |
| `sign` | `domain`, `data` (base64), `as?` | `signature` (base64), `peerId`: the node's app signature (see *App signatures*) |
| `verify` | `peer`, `domain`, `data`, `signature` (base64) | `valid`: whether it is `peer`'s app signature |
| `status` | | the node's `Status` (connections, reservations, traffic, relays) |
| `graph` | | `svg`: the connection graph as a standalone SVG document |

- `framing` is `"messages"` (default), `"live"` or `"raw"`. On `register` it applies to inbound
  channels.
- `kind` is reserved. The only accepted value is `"stream"` (the default); any other value fails
  with `unsupported_kind`. Unreliable datagrams would need datagram support in `libp2p-quic`
  (0.14 turns it off) and would work only on direct QUIC connections.
- `purpose` is a short label, e.g. `"chat"`. While the channel is open it's listed in its peer's
  connection `purposes` and shown on the graph. On `register` it applies to inbound channels.
  Every connection's `purposes` also name the protocols of open channels, plus what the node
  uses the peer for: `relay` (reserved on it, or reaching peers through it), `relaying` (we
  relay for it), `mesh` (gossipsub mesh) and `dht` (in our routing table).
- The graph puts us in the middle, relays above, peers reached through a relay beyond their
  relay, and directly connected peers below. Line style shows how a peer is reached, and edge
  labels show purposes. Rust apps get the same drawing from `Node::graph`.
- `open` connects to `peer` if needed. It tries the hint's addresses and the ones the node
  already knows first, then discovery. A hint for another peer fails with `bad_hint`; a peer
  nobody knows fails with `not_found`.

Dialling, relay reservations, credit purchases, disconnecting and external addresses aren't
requests: the node handles them (see *Node behaviour*).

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
{"ev":"hint","hint":"rtc1.…"}         // our addresses changed: publish the new hint
{"ev":"ticket","ch":3,"ticket":"rts1.…"} // a published stream moved relays: share the new ticket
{"ev":"topic","topic":"/app/search/1","from":"12D3…","data":"…"} // heard on a subscribed app topic (data base64; v2+ adds "as")
{"ev":"subscribed","ch":3,"peer":"12D3…"}   // a peer subscribed to our published stream
{"ev":"unsubscribed","ch":3,"peer":"12D3…"} // and stopped
{"ev":"header","ch":5}                // the next binary frame on ch 5 is the publisher's header
{"ev":"gap","ch":5,"lost":3}          // 3 frames were lost before the next one (a subscription,
                                      // or a live channel's peer dropped them)
{"ev":"node","event":{"type":"connected","peer":"…","relayed":true,"addr":"…"}}
```

`node` events are the library's `Event`s (connected, disconnected, hole punched, reserved,
reachability, relay announced) and go to every session. They're informational: an app doesn't
have to act on them.

### App topics

Small messages flooded to every node subscribed to a topic, over the gossipsub mesh: for
queries that should reach many peers, such as a file search, whose answers then come back on
channels. A topic name starts with `/` (at most 256 characters); the node keeps app topics apart
from its own. Messages are at most 60 KiB (`publish_failed` beyond), arrive at most once, may be
lost, and are never stored: a subscriber hears only what is published while it is subscribed.
Only subscribed nodes forward a topic. Behind NAT, a node asks the relays it holds reservations
on to carry its topics (`/libp2p-rtc/topic-relay/1`, below), so subscribers reach each other
through relays that don't use the topic themselves; publicly reachable subscribers find each
other the same way relays do.
`from` is who gossipsub says published it. Nodes accept unsigned (floodsub) messages too,
so it is a claim: sign payloads that need an author. Our own messages don't come back to us.
A subscription's queue holds 256 messages; while the client reads slower, newer ones are dropped.

### App signatures

`sign` signs with the node's identity key (that of `as`), so peers can check that data comes
from that `PeerId`: an app publishing a directory entry for its node, say. What is signed is
never only the app's data:

```
"libp2p-rtc app signature\0" || u32be(len(domain)) || domain || data
```

`domain` starts with `/` (at most 256 characters) and names what is signed, e.g.
`/freeseek/directory/1`. The fixed prefix keeps app signatures apart from everything the node
signs itself (peer records, relay announcements, flags, receipts), and the domain keeps apps
apart from each other, which is what `scopes.sign` grants. Ed25519 `PeerId`s carry their public
key, so a verifier without libp2p takes the key from the id and checks the ed25519 signature over
the bytes above; `verify` does it for clients without ed25519. Rust: `Node::sign`,
`libp2p_rtc::sign::{message, verify}`.

### Topic relaying

`/libp2p-rtc/topic-relay/1` (request-response, CBOR), from a node to each relay it holds a
reservation on, whenever its app topics change and every 30 s:

- request `{topics: [name, …]}`: every app topic it wants carried (at most 16), replacing what it
  asked before; `[]` for none. A relay forgets a peer's topics 95 s after it last asked, or when
  it disconnects.
- response `"Joined"`, `{"Pay": {"owed": n}}` (carried, but the peer is past its free allowance:
  it should buy at least `n` bytes of credit with a metering challenge), or `{"Refused": why}`
  (not relaying, over 16 topics, or 1024 topics carried in all).

The relay subscribes to the topics on gossipsub, and provides each in the DHT under the key
`/libp2p-rtc/topic-providers<topic>` (re-provided every 5 min). Relaying nodes look up the other
providers of their topics, and again every 30 s while a topic has fewer than 3 relays in its
mesh, and dial up to 3: a topic's relays connect, and its messages cross between them. DHT
servers store provider records for such keys only.

Carrying costs what relaying does: for a message on a topic the relay carries but none of its
own apps uses, the peer that handed it over pays the message's size times the mesh peers the
relay forwards it to, in the same ledger as circuits. Messages from announced relays are free
(they were charged where they entered), and so is a relay's own topics' traffic. A peer a whole
allowance past its credit is ignored by the relay's gossipsub (all topics) until it pays.

### Flow control

- **Live channels** take every frame at once: credit comes back as soon as the node has it.
- **Client → node: credit.** Each channel starts with `window` frames of credit (16). The node
  returns credit once a frame has entered the channel's send window, which only has room after
  the peer's app has read earlier messages: at most `window` messages and `windowBytes` (4 MiB)
  unread, though a larger message goes alone. Sending a frame without credit is a protocol error,
  and the node closes the session. A channel holds at most `window` frames from the client
  plus `window` unacknowledged messages.
- **Node → client: no credit** by default. The node writes as fast as the client reads. A slow client stalls
  the WebSocket, the node stops reading streams, and libp2p's flow control pushes back on the
  peers. That stalls every channel of the session, and never happens for a browser, which reads
  its WebSocket however slow the page is: for those, receive credit.
- **Node → client: receive credit**, for sessions whose `hello` (any version) says
  `recvCredit: true`; the reply's `limits.recvCredit` is then `true` (older nodes leave it out and
  send without credit). Each channel starts with `window` frames of receive credit, and each
  binary frame the node sends on it takes one. The client returns credit with `credit` as its
  app reads the frames, and never holds more than `window` (`bad_request` otherwise). Without
  credit the node doesn't read the channel, so nothing is acknowledged and the peer's sends
  wait; a `raw` stream isn't read, and libp2p's flow control stops the peer. Events (`gap`, `eof`
  and the rest) take no credit, subscriptions have none (their relay drops frames for whoever is
  behind), and what a channel still held when it was aborted comes without credit, before its
  `closed`.

### Errors

Request errors: `bad_request`, `bad_hint`, `not_found`, `dial_failed`, `open_failed`,
`protocol_taken`, `not_registered`, `unknown_channel`, `unsupported_protocol`,
`unsupported_kind`, `no_credit`, `shutdown`, `internal`, and in version 2 `tor_policy`.

`closed` errors: `reset`, `resume_timeout`, `protocol_error` (the peer broke the wire format),
`peer_shutdown` and `peer_restarting` (the peer's node stopped; it said whether it'll be back),
`io` (raw streams).

The session ends with a WebSocket close frame on protocol violations (`1008`: a request before
`hello`, data without credit, malformed frames), and when the node stops (`1001`) or restarts
after a config change (`1012`).

### Version 2

Every node runs Tor (Arti): it hosts an onion service and reaches onion addresses. A v2 session
picks the identities it uses in `hello`:

```jsonc
→ {"id":1,"op":"hello","version":2,"regular":{"tor":true},"onionOnly":true}
← {"id":1,"ok":{"regular":{"peerId":"12D3…A","hint":"rtc1.…"},
                "onion":{"peerId":"12D3…B","hint":"rtc1.…"},
                "limits":{"maxMessage":16777216,"window":16,"windowBytes":4194304}}}
```

- **`regular`**: the node's own identity. `{"tor": true}` (the default) uses Tor as the last
  resort and publishes the onion address in the hint. `{"tor": false}` leaves onion addresses
  out of the hint and keeps the session's channels off Tor, both ways: channels peers open over
  Tor on its protocols are refused. `false`: no regular identity.
- **`onionOnly`** (default `false`): the session also gets its own Tor-only node, with a peer id
  and onion address made for it and forgotten when the session ends. Nothing on it reveals the
  machine's IP: no clearnet transports, DNS, relays or hole punching. Its hint has only the
  onion address, which is reachable once Tor has published the service (up to a few minutes).
- A session needs at least one of the two. A key that's absent or `null` in the reply means
  the session doesn't have that identity.

Changes to the requests:

| op | v2 |
|---|---|
| `get_node_hint` | `regular` and `onion`, as in the `hello` reply |
| `register` | registers the protocol on every identity the session has |
| `open` | also `as?` (`"regular"` or `"onion"`) and `tor?` (`"auto"`, `"never"`, `"only"`) |
| `status`, `graph` | also `as?`: of that identity; the regular one by default |

- **Which identity opens a channel:** `as` if given. Otherwise a hint with only onion addresses
  goes to the onion identity (if the session has one), anything else to the regular one.
- **`tor` on `open`** (regular identity): `"never"` keeps the channel off Tor, `"only"` puts it on
  Tor even next to a clearnet connection, `"auto"` is the session's default. A channel keeps its
  choice when it resumes. On the regular identity, `"only"` routes through Tor but doesn't hide
  the node's IP from the peer (identify and the hint carry its clearnet addresses): that's what
  the onion identity is for.
- **`tor_policy`** errors: asking for what the session's identities don't have, e.g. `"only"`
  with `regular: {tor: false}`, `"never"` on the onion identity, or `as` naming an identity the
  session didn't ask for.

Changes to the events: `incoming` carries `"as"`, the identity the channel came to.
`{"ev":"hint","as":"regular","hint":…}` is the regular identity's new hint (without onion
addresses if the session asked so). `node` events are the regular identity's, and onion-only
sessions don't get them.

### Version 3

Version 3 is version 2 with permissions: the node decides what each app may do, instead of the
`--allow-origin` list and `--token` deciding who may connect at all. Any page or program may open
`/v3`; until it's authorized, its session can only authenticate. The node sees the page's
`Origin` (native programs send none) and shows it when asking the user.

#### `hello`

```jsonc
→ {"id":1,"op":"hello","version":3,
   "regular":{"tor":false},"onionOnly":false,           // identities, as in version 2
   "app":"Spore",                                        // shown when asking the user
   "scopes":{"protocols":["/spore/"],"status":true},     // what the app asks for
   "auth":{"token":"…"}}                                 // or {"code":"…"}, {"fsNonce":"…"}, or none
```

- **`scopes.protocols`**: protocol prefixes the app may `register` and `open`, e.g. `"/spore/"`.
  **`scopes.status`**: whether it may use `status` and `graph` and gets `node` events (they show
  who the node talks to). **`scopes.topics`** (optional): app topic prefixes it may
  `topic_subscribe` and `topic_publish`, e.g. `"/spore/"`. **`scopes.sign`** (optional): signature
  domain prefixes it may `sign` under. Anything else fails with `forbidden`.
- **`auth.token`**: a grant's token from an earlier approval, or the node's `--token`, which grants
  everything (for apps that start their own node). A grant's token only counts with the same
  `Origin` it was approved for (none, for native programs). `?token=` on the URL is the same as
  `auth.token`.
- **`auth.code`**: a code from the redirect flow, exchanged for the grant's token (below).

Authorized, the reply is version 2's plus the grant: `{"regular":…,"onion":…,"limits":…,
"grant":{"scopes":…,"origin":…},"token":"…"}`; `token` only when it's new (code exchange). If the
app's credential is missing, unknown, revoked or for another origin, the reply is a challenge,
with `rejected` saying why when a credential was given:

```jsonc
← {"id":1,"ok":{"challenge":{"ui":"http://127.0.0.1:7700/approve/5f1c…",
                             "fs":{"path":"/home/me/.local/share/rtc-node/auth-cookie",
                                   "nonce":"…","proof":"…"}},
                "rejected":"unknown token"}}
```

The session then stays open, waiting. Every request but `auth` fails with `unauthorized`.

#### Challenge: `fs` (native programs)

Proves the program can read a file only the node's user can: `<state-dir>/auth-cookie`, 32 random
bytes, mode 0600. Offered only to sessions without an `Origin`, and only when `hello` sent
`auth.fsNonce` (32 random bytes, hex). The cookie never crosses the WebSocket, and the node proves
itself first, as Tor's SAFECOOKIE does:

- node `proof` = HMAC-SHA256(cookie, `"libp2p-rtc node"` ‖ nodeNonce ‖ clientNonce)
- the client checks it, then sends `{"op":"auth","fs":{"proof": HMAC-SHA256(cookie,
  "libp2p-rtc client" ‖ nodeNonce ‖ clientNonce)}}` (nonces as raw bytes, proofs as hex)
- the reply is the authorized `hello` reply. Reading the cookie means running as the node's
  user, so the session gets every scope; no grant is stored.

#### Challenge: `ui` (asking the user)

`ui` is a page on the node (loopback only, never in a frame) that shows the app's name, its origin
(or "a program on this machine") and the scopes, with Approve and Deny. Approving stores a grant:
a token for that origin and those scopes. A pending request is used once and expires after
10 minutes. Two ways to get there:

- **Popup** (the session waits): the app opens the `ui` URL in a new window. When the user
  decides, the session gets `{"ev":"auth","granted":true,"token":"…","hello":{…}}` (`hello`: the
  authorized reply), or `{"ev":"auth","granted":false}`, after which the node closes it (`1008`).
  The page then says it can be closed.
- **Redirect** (the app's page goes away): `hello` also carries `"returnTo"`, a URL of the app's
  own origin (scheme, host and port must match `Origin`; anything else is refused), and
  `"state"`, a random value the app keeps. The app navigates to `ui`; after the decision the
  node sends the browser to `returnTo#rtc-code=<code>&state=<state>`, or
  `returnTo#rtc-denied&state=<state>`. The app checks `state`, removes the fragment
  (`history.replaceState`), and sends `hello` with `auth.code`. The code is good once, for five
  minutes, and only from the same origin; the reply carries the token for later sessions. The
  fragment keeps the code out of server logs and `Referer`, and the token never appears in a URL.

#### Grants

Grants live in `<state-dir>/grants.json` (tokens only as SHA-256 hashes). `GET /admin/grants`
lists them (app, origin, scopes, created, last used); `DELETE /admin/grants/<id>` revokes one,
which also closes its open sessions (`1008`). The admin UI shows them under *Apps*.

Errors: `unauthorized` (not authorized yet), `forbidden` (outside the grant's scopes, or a
`hello` from `Origin: null`), and `bad_request` for a `returnTo` of another origin.

Pages with an opaque origin (sandboxed frames without `allow-same-origin`, some redirects) send
`Origin: null`. They can't be told apart, so one grant would admit them all: their `hello` fails
with `forbidden`, whatever credential it carries.

`/v1` and `/v2` are unchanged: their `--allow-origin` list and `--token`.

## Replicator streams

One-to-many live streams: the publisher uploads once to a relay, and the relay copies every frame
to each subscriber. Subscribers only need to reach the relay, which browsers do over secure
websockets. Made for live media: a subscriber that can't keep up loses frames, and nobody waits
for it.

- **`publish`** picks relays (our reserved ones first, then announced and known ones that
  replicate) or uses `via`, relay addresses ending in `/p2p/<relay>`. `relays` (1 to 4, default
  1) is how many we upload to. `mirrors` (0 to 8, default 0) is how many more relays copy the
  stream from those, relay to relay, for more listeners than one relay takes (64 each); they
  need `/replicate/2`. All of them are in the ticket. The reply's `ticket` (`rts1.…`) is what subscribers need:
  the stream's id, its key and the relays' addresses. Share it like a hint. Whoever has it can
  listen.
- **Sending:** binary frames on the channel as usual, at most 65508 bytes each, with the usual
  credit. Credit comes back once the node has handed the frame to the relays.
- **`close`** ends the stream: subscribers get `eof` once the frames before it are out.
- **`set_header`** (at most 65508 bytes, after the frames sent before it): relays keep the latest
  header and send it to each new subscriber before any frame, for codec setup or the latest
  keyframe, and to current subscribers when it changes. Subscribers see a `header` event, then the header as a binary frame: first, and again after
  moving to another relay. Relays that only speak `/replicate/1` don't keep it.
- **Who listens:** `subscribed` and `unsubscribed` events name each subscriber's PeerId, on any
  of the stream's relays, once per peer. A relay that predates them doesn't say.
- **If a relay goes away,** the node moves the stream to another relay and sends a `ticket`
  event; share the new ticket. If the relay comes back within 30 s, the node takes its stream
  over again there, and subscribers see only a `gap`.
- **`subscribe`** starts on a random relay of the ticket's, so subscribers spread over them. A
  node that is one of them listens through the others, and fails with `replicate_failed` if it
  is the only one. It fails with `bad_ticket` or `replicate_failed` (e.g. `unknown`: no relay in the
  ticket has the stream). Frames arrive as binary messages, losses as `gap` events, the end as
  `eof` then `closed`. If the relay connection breaks, the node subscribes again on the
  ticket's relays for a minute before the channel closes with `replicate_failed`. Sending on a
  subscription is a protocol error.
- **Cost:** the relay charges the publisher for what it uploads and each subscriber for what it
  receives, from the same credit as relayed circuits. It asks for proof-of-work once credit runs
  low, before frames are dropped, and again every 10 s while it stays short. The node pays by
  itself, in the background so frames keep coming: what the relay says it owes, at least 64 MiB
  (browsers 64 MiB at a time).

**Wire** (`/libp2p-rtc/replicate/1` and `/2`), for other implementations: messages of `u8 kind`, `u32
len` (big-endian) and `len` bytes, at most 64 KiB. Kinds:

| kind | name | from | payload |
|---|---|---|---|
| 1 | `CREATE` | publisher | 16-byte stream id, chosen by the publisher |
| 2 | `SUBSCRIBE` | subscriber | 16-byte stream id |
| 3 | `OK` | relay | |
| 4 | `ERROR` | relay | `taken`, `full`, `unknown` or `off`, then the stream closes. After `OK`, to a publisher: `unpaid` (out of credit for `unpaid_grace`, 30 s by default, despite `PAY`); its subscribers' streams there close without `END` |
| 5 | `DATA` | publisher, relay | one frame, forwarded unchanged |
| 6 | `END` | relay | the publisher closed its stream |
| 7 | `PAY` | relay | credit is running out: buy some (`/libp2p-rtc/metering/1`). `u64` BE: what the peer owes beyond what it gave (empty from older relays). Sent again every 10 s while credit stays short |
| 8 | `JOINED` | relay | to the publisher: a subscriber's PeerId (bytes). Also, for each current subscriber, after a `CREATE` that takes the stream over again |
| 9 | `LEFT` | relay | to the publisher: that subscription ended |
| 10 | `HEADER` | publisher, relay | (`/2` only) a sealed header: the relay keeps the latest, sends it to each new subscriber right after `OK`, and to current ones when it changes. One it can't send for want of credit goes before the subscriber's next frame: none goes before it |
| 11 | `MIRROR` | publisher | (`/2` only, first message) `id ‖ (u16 len ‖ multiaddr)…`: subscribe to stream `id` on the relay at those addresses and copy it. `OK`, or `ERROR` `taken`, `full` or `upstream` |

- **Versions:** relays serve `/1` and `/2`; publishers and subscribers try `/2` first. `/2` adds
  `HEADER`, which relays send only to `/2` subscribers, and `MIRROR`. Relays ignore kinds they
  don't know from a publisher.
- **Mirrors:** the relay asked to `MIRROR` subscribes upstream like anyone, pays the upstream
  relay for what it receives, and charges the publisher for it like an upload. Its room belongs
  to the publisher, who gets `JOINED`, `LEFT` and `PAY` on the `MIRROR` stream and sends nothing
  more on it. The mirror ends when the upstream stream ends or breaks, or the publisher closes
  its `MIRROR` stream; a `CREATE` of the publisher's for the same id takes the room over.
- **Frames:** inside `DATA`, `u64 seq ‖ u32 epoch` (the nonce, in clear) then ChaCha20-Poly1305
  ciphertext under the ticket's key. Headers are sealed the same way with the top bit of `seq`
  set, counting their own sequence. `seq` counts from 0 per publication, and `epoch` is
  random per publication. A subscriber reports the gaps in `seq` as lost frames, and drops
  frames it has seen.
- **Ownership:** the relay ties an id to the peer that created it; another peer's `CREATE` gets
  `taken`.
  - **Broken stream:** if the publisher's stream breaks, its `CREATE` within 30 s takes the id
    over again.
  - **Clean close:** if the publisher closes its stream, subscribers get `END`.
  - **Idle:** a stream without frames for 60 s ends.
- **Relay limits** (announced with its relay limits as `replicate`):
  - 256 streams, 4 per publisher, 64 subscribers per stream;
  - a queue of 32 frames or 256 KiB per subscriber, and 64 MiB for all of them together. When a
    queue is full, its oldest frames are dropped.

## Onion relay

Browsers have no Tor. A relay dials onion addresses for them and pipes the bytes, so a browser
reaches onion-only peers. Native nodes dial onion addresses themselves.

- **Address:** `<relay addr>/p2p/<relay>/p2p-circuit/onion3/<addr>:<port>/p2p/<peer>`. A browser
  turns each bare `/onion3/…` address it dials into this form, through up to 2 relays whose
  announcement has `limits.onion`. Other peers can dial such addresses too.
- **Wire** (`/libp2p-rtc/onion-relay/1`, a stream on the client's connection to the relay):
  1. The client sends the onion address's 35 bytes (its v3 public key, checksum and version),
     then the port as `u16` BE.
  2. The relay answers with one byte: `0` OK, `1` off (not relaying), `2` out of credit (pay over
     `/libp2p-rtc/metering/1`), `3` full, `4` unreachable, `5` timed out. Any answer but `0` is
     followed by the stream closing.
  3. After `0` the stream is the onion connection's byte stream: the client runs the usual
     Noise and yamux over it, end to end with the peer. The relay first checks that the
     client's first 20 bytes are multistream-select's header (`\x13/multistream/1.0.0\n`), and
     closes the stream if they aren't.
- **Relay limits** (announced with its relay limits as `onion`): `max_pipes` 16,
  `max_pipes_per_peer` 2, `max_pending_dials` 8 (Tor dials in progress) and `dial_timeout`
  60 s. A pipe also ends at the circuit limits: `max_circuit_bytes` (both directions together)
  and `max_circuit_duration`.
  The relay admits a pipe as it admits a circuit: while relaying, and while the client's balance
  plus the free allowance is positive. Pipes count toward its load.
- **Billing:** the relay counts the bytes itself, both ways, as on a circuit. What the client
  sends it pays for; what the relay pipes back it pays for too, since the onion peer can't, and
  the client counts the same bytes as it reads them. Both sides keep them in the
  ledger (`piped_for_them` and `piped_for_us` in `ledger.json`), so a client pays them off with
  proof-of-work like any other debt.
- **Privacy:** the relay connects to the onion address over Tor, on circuits of its own, so
  the peer's IP stays hidden. The relay does learn the client's IP and the onion address it
  dials.

## Channel wire format

### `raw`

The libp2p stream's bytes, unchanged. Half-close is the stream's half-close. A stream cut off
before it was closed (`reset`, or its session ended) is reset, and its peer reads an error (`closed`
with `io`), never a clean end of what arrived: on QUIC and on yamux alike (`vendor/libp2p-quic`,
`vendor/yamux`).

### `messages`

There are two versions, told apart before the first frame. A message channel on protocol `P` is
also offered as `P+rtc/2`: an opener proposes `P+rtc/2` first and `P` second, and an acceptor
accepts both, so two current nodes speak v2 and a node that knows only `P` speaks v1. v2 differs
from v1 in three ways, marked *v2* below: KEEPALIVE, frame types a node doesn't know are skipped
(not an error), and a resume is always RESUME. Later additions take new frame types within v2.

The stream carries frames of the form `u8 type | u32 BE length | body`:

| type | body |
|---|---|
| `0` HELLO | `[u8; 16] channel id | u64 BE frames read` |
| `1` DATA | one message, at most 16 MiB |
| `2` ACK | `u64 BE` count of frames the receiving app has read |
| `3` FIN | empty: the sender sends no more DATA on this channel |
| `4` RESET | empty: abort the channel |
| `5` SKIP | `u64 BE`: the sender dropped this many messages here (live). Counts as one frame |
| `6` GOAWAY | `u8`: 1 if the sender's node is restarting, 0 if it's shutting down. The channel ends |
| `7` RESUME | as HELLO: the opener's first frame on a new stream for a channel it has (see *Resumption*) |
| `8` KEEPALIVE | *v2*, empty: the sender is still there |

- Both sides send HELLO first. The opener picks a random channel id and starts its count at 0.
  An acceptor answers RESET if the protocol isn't accepted any more.
- DATA and FIN frames are numbered implicitly per direction from 0. FIN counts as a frame. The
  numbering continues across streams.
- The sender keeps every DATA and FIN frame until it's acknowledged, and has at most `window`
  (16) unacknowledged DATA frames holding at most `windowBytes` (4 MiB); a larger message goes
  out alone.
- The receiver acknowledges frames once its app has *read* them, not on arrival. That way the
  sender's window also bounds what waits unread at the receiver. The receiver holds the sender
  to it: DATA more than 33 frames (`window` DATA, a SKIP before each, FIN) or 16 MiB past what
  it has acknowledged (or, on a new stream, said it received) is answered with RESET, and the
  channel ends with `protocol_error`. It sends ACK at least every
  `window / 2` frames or `windowBytes / 2` bytes read, and as soon as its app has read everything that arrived.
- The channel ends cleanly once both sides have sent FIN and had it acknowledged, and have
  acknowledged the other's FIN. Each side then closes its half of the stream.
- Like TCP, DATA that arrives after the app dropped its reader is answered with RESET.
- A live sender takes queued messages into the window as acknowledgements make room, oldest
  first, sending SKIP before the next DATA when it dropped some. A FIN waits for the queue.
- A node that shuts down or restarts sends GOAWAY on every channel first, so its peers don't
  wait for a resumption that can't come. Older nodes don't know the frame and see a broken
  stream instead.
- *v2*: each side sends KEEPALIVE every 5 s, and a side that has received nothing at all on the
  stream for 30 s (not a byte: a large message coming slowly counts) treats the stream as broken
  and resumes. That is how a channel finds a dead stream on a connection that looks alive.
- *v2*: a frame of a type above 8 is skipped. In v1 any unknown type is an error.

### Resumption

When the stream breaks (connection lost, or the relayed connection is closed after hole
punching), both sides keep the channel state for 60 s and tell their sessions `stalled`.

1. Each side reconnects to the other: on addresses it knows, then through discovery.
2. Only the side that originally opened the channel opens a new stream. It starts with RESUME
   (not HELLO), which carries the same channel id and its count of frames its app has read (as an
   ACK would), not of frames received.
3. The acceptor matches the id (and the peer), replies with its own HELLO, and both sides resend
   every frame after the other's count. Sessions are told `resumed`. Frames a side received but
   its app hasn't read yet come again; it drops those copies. So a HELLO, like an ACK, gives the
   sender credit only for what was read, and however often a channel resumes, a reader holds at
   most a window. (Nodes from before this counted frames received, which let the sender send
   another window with each resume; their HELLO still works with these, both ways.)
4. A RESUME with an unknown id is answered with RESET, and the channel closes with `reset`. This
   happens when the peer restarted or the channel already ended there. RESUME never opens a
   channel: a HELLO with count 0 does, and that is also what an opener that has read nothing
   would resume with.
5. Compatibility with nodes from before RESUME, which speak v1: they can't decode it and drop the
   stream, so a v1 opener whose RESUME gets no answer (the stream ends or errors, other than by
   timing out) resumes with HELLO for the rest of that resume. In v2 the peer is known to take
   RESUME, and an unanswered one is simply tried again. They resume with HELLO themselves, which an
   acceptor takes for a known id; for an unknown one it answers RESET to a non-zero count, and,
   to a count of 0, it also answers RESET if the id is one of the last 4096 channels that ended on
   it, rather than starting a new channel mid-stream. In v2 a HELLO only ever opens a channel.
6. After 60 s without resuming, the channel closes with `resume_timeout`.

KEEPALIVE (v2) is what guarantees a dead stream is found. What follows finds most of them
sooner, and is all v1 channels have. yamux doesn't wake the streams of a connection the local
node closed itself, which is what
happens to the relayed connection after a hole punch, and a write to such a stream can hang
rather than fail. So a channel knows the connection its stream is on, and stalls as soon as that
connection closes. When another connection to the same peer closes, it writes a repeated ACK,
which fails on a dead stream; it also writes one as soon as it has a stream (opened or resumed),
so a connection that closed before it was listening is caught too. A connection that goes quiet
without closing (a peer gone behind Tor, a path silently dropped) is closed after 3 pings in a row
fail (15 s apart, 20 s timeout), so its channels stall too. Its channels stall at once: libp2p's
close can wait forever to flush to the dead path, so from then on the node no longer counts the
connection, and new streams and dials ignore it.

## Node behaviour

The node makes the reachability decisions itself:

- **Reservations.** While no public address is confirmed (AutoNAT says unreachable, or nothing
  is known yet), the node holds reservations on 2 relays. Public IPv4 and IPv6 count alike;
  private, CGNAT, unique-local and overlay (outside 2000::/3) addresses don't. It prefers relays where we have credit,
  then the lowest RTT. A lost reservation is replaced. The resulting circuit addresses appear in
  `addresses`.
- **Credit.** When a relay refuses us, or we owe a connected relay anything, the node buys credit
  with proof-of-work: a debt is settled with one challenge, which a relay allows beyond its
  `max-pow-bytes` up to what the payer owes it. A challenge carries the issuing relay's and the payer's peer IDs, both
  covered by the hash; the node solves only challenges issued by the relay it asked, for itself.
  It solves at most 2^31 hashes (about 2 CPU-minutes) per relay per hour, checked before
  solving; past that it stops paying that relay, and ranks it with the failing ones, until the
  hour is over.
- **Connections** close on the idle timeout. Apps don't disconnect peers.
- **Hole punching.** When DCUtR succeeds, the relayed connection is closed, and its channels
  resume on the direct one.
- **Off Tor.** About once a minute, the node looks for peers it reaches only over Tor.
  - **How:** it dials their clearnet addresses: what it remembers, its peer book, and a fresh
    lookup. Direct addresses count, and so do relay circuits, except through relays the node
    reaches over Tor itself.
  - **On success:** the Tor connection is closed, and its channels resume on the new connection.
    A channel to that peer opened with `tor: "only"` keeps the Tor connection.
  - **On failure:** the peer is left alone for 2 minutes, doubling up to 30.
  - **Never:** in onion-only mode.
- **Dialling order.** Clearnet addresses we remember come first, then what a lookup finds, and
  onion addresses last.
- **Relay list.** `relays.json` in the state dir starts from the built-in bootstrap relays and
  grows from relay announcements. At startup the node connects to a few of them, which is also
  how it joins the announcement topic. After a failed dial or reservation a relay is left alone
  for 30 s, doubling per further failure up to an hour, and ranks after relays that aren't
  failing. A relay that hasn't announced or been reachable for 7 days, or has failed for a day
  without a success, is dropped; built-in relays are never dropped. Those clocks only run while
  the node has a connection to a public address (IP, DNS name or onion; LAN peers don't count):
  offline, every relay looks dead. Back after more than a minute without one (offline, or not running), it ends every backoff and doesn't count
  the gap.
- **Relay announcements**, gossipsub topic `/libp2p-rtc/relays/1`: a relay with a confirmed
  public address publishes a signed envelope (domain `libp2p-rtc-relay-announcement`, payload
  type `/libp2p-rtc/relay-announcement/1`), JSON `{seq, addrs, limits, load, family}`: `seq` its
  unix seconds (dropped after 5 minutes), `addrs` its dialable addresses, `limits` its
  `RelayLimits`. It publishes every 60 s, when a peer subscribes and when its `load` changes, at
  most every 10 s. `limits.onion`, if present, says the relay pipes connections to onion
  addresses (see *Onion relay*); relays that don't, and older ones, leave it out.
  - `load` is `none`, `moderate` (past 80% of any of its limits: reservations, circuits,
    replicator streams or their queue memory) or `severe` (past 90%); it drops back only below
    70% and 80%. Older nodes send none, read as `none`.
  - `family`, optional, is the relay operator's: `{key, sig}`, a protobuf-encoded public key the
    operator's relays share and its signature over `libp2p-rtc-family` followed by the relay's
    peer id bytes. One that doesn't check out is ignored. The family's id is its key's peer id.
- **Diversity.** Relays and peers are grouped by their public addresses: an IPv4 /16, an IPv6
  /32 (IPv4-mapped IPv6 as IPv4), a DNS name, and a relay also by its family. Loopback, private,
  link-local, CGNAT, onion and circuit addresses are in no group. The node reserves on relays in
  groups apart from those it holds, and a replicator stream goes to relays apart from each other,
  falling back to the others when nothing else works. Mesh dials go to new groups first. The
  relay list takes at most 4 relays per group from announcements (built-in relays and relays it
  has reached don't count), and the peer book keeps at most 2 peers per group.
- **Load.** A `severe` relay gets no new reservations or replicator streams (those it carries
  stay), and refusing one doesn't count against its score; `moderate` relays rank after the
  rest. A `severe` announced more than 5 minutes ago counts as `moderate`.
- **Too few relays.** While it holds fewer reservations than it wants (2) and knows too few
  relays to try, the node asks its connected peers for the relays they know (at most once a
  minute, each peer at most every 10 minutes), and failing relays back off at most 5 minutes
  instead of an hour. It looks at reservations again at once when it connects to a relay or
  hears of a new one.
- **Relay scores.** The node scores how each relay treats it: a reservation accepted, a stream
  taken, proof-of-work credited in full count as good; a reservation refused while connected
  (0.5), a replicate stream cut while the connection stays up (1), and proof-of-work rejected or
  credited short (3) count as bad. So do the node's own tests (below): a pass is good, a
  failure bad (1). The score is (good + 1) / (good + bad + 2), every event's
  weight halving after 3 days. Below 0.5 with 10 events' weight of evidence a relay is
  **demoted** (ranks last); below 0.2 with 20, the bad events spread over an hour or more, it's
  **flagged** and not used for reservations or publishing until it recovers. The user can
  **block** a relay (admin API, `Node::block_relay`): never used, never forgotten. Relays an app
  names in `publish`'s `via` are used regardless. Design: `plans/trust.md`.
- **Relay tests**, `/libp2p-rtc/relay-test/1` (after I2P's tunnel tests). About every 10
  minutes (plus up to a third at random) the node tests each relay it holds a reservation on,
  unless a circuit runs through it right now. It asks a peer it's directly connected to (a
  helper; peers in other subnets than the relay first, up to 4) to dial its circuit address
  through the relay and send a nonce there. Raw streams; each starts with a kind byte:
  - `1` (ask, on the direct connection): `u16 len (BE) | circuit address bytes | 16-byte
    nonce`. The helper dials only `/…/p2p/<relay>/p2p-circuit/p2p/<asker>`, each (asker, relay)
    at most every 10 minutes. It reaches the relay directly, dials the circuit next to its
    direct connection, sends the nonce on it, and answers one byte: `0` sent, `1` the relay
    wouldn't carry the circuit, `2` couldn't reach the relay, `3` declined.
  - `2` (nonce, on the connection through the relay): the 16-byte nonce, then 64 KiB.

  A nonce arriving on a connection the relay carries passes the test. A helper that answered
  `0` or `1` without one arriving counts as a failure; two helpers failing fail the test, so
  one lying helper (or one out of credit with the relay) can't. `2` and `3` give no verdict.
- **Replicator canaries.** A publisher with 2 or more relays listens to its own stream through
  each of them for 30 s about every 10 minutes. A relay that lost frames while another lost none
  counts a failure (1), one that lost none a pass; if none was clean, nothing counts.
- **Web of trust.** The node's user (`trust.json`, the admin UI) trusts peers to judge relays,
  each with a weight from 1 to 100, or distrusts them (0, never signed or shown to anyone). The node signs each as a trust edge (a signed envelope,
  domain `libp2p-rtc-trust`, payload type `/libp2p-rtc/trust/1`, JSON `{truster, trusted,
  weight, issued, expires}`, valid a year and signed again at every start and change). It asks
  each peer it trusts for its edges when it connects to it and every 10 minutes, on
  `/libp2p-rtc/trust-exchange/1`: request-response with CBOR bodies, the request its own signed
  edge to the responder as a byte string, the answer the responder's edges as byte strings. A
  node answers only a peer whose edge checks out (signed by the asker, naming the responder),
  otherwise with nothing; its answer replaces what it said before. A peer counts its weight / 100
  if the user set one (0 for a distrusted peer), whatever trusted peers say of it; otherwise half
  the product of the weights on its best second hop; nothing beyond 2 hops counts. Design: `plans/trust.md`.
- **Relay flags**, gossipsub topic `/libp2p-rtc/relay-flags/1`: a node's signed opinion of a
  relay (domain `libp2p-rtc-relay-flag`, payload type `/libp2p-rtc/relay-flag/1`, JSON
  `{flagger, relay, kind, score, evidence, issued, expires, proof}`). `kind` is `scored` (its
  relay score flagged the relay), `blocked` (its user blocked it), `cleared` (it takes an earlier
  flag back) or `contradiction` (`proof` holds two announcements the relay signed with the same
  timestamp and different limits). A node publishes its flags when they change and every 30
  minutes while they stand; they expire after a week. It never passes on others' flags as its
  own. Every node forwards flags; each keeps only those from peers in its trust set (and
  contradictions, which it checks), the newest per flagger. Counting: any flag that counts
  **demotes** the relay; flags weighing 1 or more in total (one fully trusted peer, or two a hop
  further) make the node **avoid** it, unless its own score for the relay is above 0.8 with 20
  events' weight; a contradiction weighs 1 for everyone.
- **Relay exchange**, `/libp2p-rtc/relay-exchange/1`: request-response with CBOR bodies. The
  request is `null`; the answer is up to 32 byte strings, signed relay announcements: the
  responder's own, if it's a relay, and the fresh ones it has heard. Each is checked like one
  heard on the relay topic.
- **Discovery**, below.

Bootstrap relays:

```
/ip4/65.21.82.174/udp/4001/quic-v1/p2p/12D3KooWSmjaPQihdewZJfqxdDP2GMBmgSZrWw3SVwX2yKdy7USt
/ip4/164.132.57.192/udp/4001/quic-v1/p2p/12D3KooWLu2ouvLe4qD3mLVod4JnY1Uxa2D2ZWimxt7wKoiQBFuB
```

## Discovery

A peer record is a libp2p signed envelope (domain `libp2p-rtc-peer-record`, payload type
`/libp2p-rtc/peer-record/1`). Its JSON payload is `{"seq": <unix ms>, "addrs": [...]}`, with each
address ending in `/p2p/<peer>`; relay circuits and onion addresses are included. It travels
three ways:

- **Gossipsub** topic `/libp2p-rtc/peers/1` (also reaching floodsub peers). Every node publishes its record when its addresses
  change, every 20 min, and when a peer subscribes (at most every 10 s). Every node caches what
  it hears for 2 h.
- **Kademlia DHT** on protocol `/libp2p-rtc/kad/1`, separate from IPFS's. The record is stored
  under the key `/libp2p-rtc/peer/` + peer id bytes, with a 2 h TTL, republished every 20 min.
  Nodes with a confirmed external address (relays, public nodes) serve the DHT; the others are
  clients. Servers store a record only if it's signed by the peer its key names and is newer
  than the one they have, so nobody can overwrite another node's addresses.
- **Hints:** `rtc1.` + base64url (no padding) of the envelope. Hints aren't checked for age:
  apps may keep them a long time, and a stale address just fails. So that a hint can be pasted
  (around 500 characters), it names only one circuit per relay and up to 4 confirmed public
  addresses; a node with neither names its best 4 listen addresses. Its addresses may leave out
  the trailing `/p2p/<peer>`, which readers add back. Everything else is in the full record.

To connect to a peer, the node tries the hint's addresses and those it already knows (including
the DHT routing table). If that fails, it takes the cached flooded record or looks the peer up in
the DHT, and dials what it finds. Relay circuits are dialled first, then public, private and
loopback addresses; DCUtR upgrades a relayed connection to a direct one. Loopback and link-local
addresses are left out when the peer has a public or private one: they'd reach a node on our own
host (often on the same port, 4001), whose wrong peer id fails the whole dial.

**Peer exchange** is a libp2p request-response protocol with CBOR bodies. The request is `null`.
Nodes looking for mesh peers ask once per connection, on `/2` if the peer speaks it; every node
answers both.

- **`/libp2p-rtc/pex/2`:** the answer is up to 16 signed peer records (byte strings, the same
  envelopes as above) of the most recently seen peers in the responder's peer book, without the
  asker. Peers it has no fresh record for are left out. Each is checked like a flooded record:
  signed by its peer, fresh, and kept only if newer than what we have. Nobody can make a node
  believe addresses a peer never claimed. A node takes at most 2 peers per subnet (see
  *Node behaviour*, "Diversity") from one answer, on either version.
- **`/libp2p-rtc/pex/1`**, for older nodes: up to 16 `[peer id, [address, ...]]` pairs from the
  same peers, on circuit, public and DNS addresses only. The pairs aren't signed. Dials
  authenticate the peer id, so a wrong address only fails. A node keeps at most 8 addresses
  for each of 16 peers.

A node's record (flood, DHT) names at most 32 of its addresses, in that order, with IPv4
and IPv6, QUIC and TCP taking turns within each class: hosts with many IPv6 addresses would
otherwise exceed Kademlia's 16 KiB messages. DHT servers keep 8 addresses per peer.

## Admin API

On the WebSocket's port. With `--admin-token`, requests need `Authorization: Bearer <token>`;
without one, they must come from loopback. The Origin check applies as for sessions. On top of
that, the node's own pages count as same-origin, but only when loaded from an IP address or
`localhost`. A DNS name could be rebound to the node by a hostile page.

- `GET /admin` returns the config path, the config file's settings, the flags, the effective
  settings, `status`, credit `balances` per peer, the bootstrap relays, addresses, the hint, and
  the counts of sessions and open channels (`channels`), and `relayBook`: every relay the node
  knows, with its `standing` (`good`, `demoted`, `flagged`, `avoided`, `blocked`), `score`,
  `evidence`, `flags` (the flags against it that count for us: flagger, kind, weight), `load`
  and `family` (from its announcement); `relayDecisions`: the latest 50 relay choices, each
  `{at, kind, candidates, picks}`: `kind` `reserve` or `stream`, `candidates` the best 8 in the
  order tried with their rank keys (`relay`, `behind`, `load`, `credit`, `rtt_ms`, `groups`),
  `picks` the relays tried with `ok`, `held_secs` once one that worked ended (the reservation, or
  for a stream our connection to the relay), and `bytes` and `bytes_per_sec`: what the relay
  carried for us since the pick, through its circuits (counted by the connection a stream runs
  on, else for peers reachable only through it) and on streams with it, both ways
  (see *Node behaviour*, "Relay scores"), and `trust`: `trusted` (peer → weight), `weights`
  (how much each peer within 2 hops counts, 0 to 1) and `edges` (see "Web of trust"), and
  `trustSuggestions`: up to 10 peers the user might trust, `{peer, trusted_by, weight, bytes,
  last_seen}`: peers that peers it trusts trust, and peers apps exchanged at least 64 KiB with on
  channels since start (not relays), never ones it already trusts or distrusts. The node never
  trusts them on its own; the admin UI offers Trust, Distrust and Hide for each.
- `GET /` is the admin web UI: an overview, the connection graph, peers, known relays,
  addresses and the hint, a relaying switch, and a form for every setting. It's plain HTML and
  JavaScript (`src/bin/rtc-node/ui/`) on top of the endpoints here. It asks for the admin token
  when one is set.
- `GET /admin` also lists every option (`options`: key, help, kind), which the UI's form is
  built from.
- `GET /admin/graph.svg` is the connection graph (the `graph` op's SVG), with reserved slots,
  credit and traffic. `GET /admin/graph` is a page that polls it; with an admin token, open it as
  `/admin/graph?token=<admin-token>`.
- `GET /admin/flow` is flow control right now, cheap enough to poll every few seconds:
  - `channels`: every open message channel of the node, each `{peer, protocol, opener, state,
    unacked, unacked_bytes, latest_queued, unread, unread_bytes, resumes}`. `state` is `open`,
    `stalled` (waiting to resume) or `closing`. `unacked` are messages sent (or waiting for the
    window) that the peer's app hasn't read: at most 16, and 4 MiB in `unacked_bytes` (a larger
    message alone). `latest_queued`: `live` messages held back while the window is full (at most
    16). `unread`: frames received that the node's client hasn't taken; a peer can't send more
    than 33 ahead (16 messages, a SKIP before each, FIN). `resumes`: times it moved to a new
    stream.
  - `replicate`: on a node that may relay with `replicate` on (it serves the streams while it relays), `{queued_bytes, max_queued,
    queue_frames, queue_bytes, streams}`, each stream `{publisher, phase, subscribers}` (`phase`
    `live`, `unpaid` or `away`; no stream ids), each subscriber `{peer, frames, bytes}` queued for
    it. Otherwise (onion-only, `replicate` off, `is-relay` false, browsers) `null`.
  - `sessions`: every WebSocket session, `{version, recvCredit, outQueued, outQueue, onion}`:
    `outQueued` messages wait for the WebSocket, of at most `outQueue`; `onion` is a v2 session's
    onion-only node's own `{channels, replicate}`, or `null`.

  The web SDK's `flow()` returns the same `{channels, replicate}` for the browser's node.
- `PUT /admin/trust/<id>` with `{"weight": 0..100}` trusts a peer to judge relays (0
  distrusts it), `DELETE` forgets it (`204`); saved to `trust.json` at once. Only here and in the file: no client-protocol
  request changes trust.
- `POST /admin/relays/<id>/block` blocks a relay, `DELETE` unblocks it (`204`); saved to
  `relays.json` at once. Blocking disconnects it.
- `PATCH /admin/config` takes a JSON object of settings to change (`null` removes a key). They're
  validated and written to the config file, then the node restarts with them: sessions close
  with `1012` and reconnect. The new node waits up to 10 s for listen ports the old one still
  holds (QUIC keeps its socket while connections drain). The reply lists keys that flags
  override, since those don't change.

Example: `curl -X PATCH localhost:7700/admin/config -H 'content-type: application/json'
-d '{"is-relay": true, "port": 4001, "external-ip": ["203.0.113.7"]}'`.

## Configuration

Every option is a CLI flag and a key in the config file (`--config`, default
`<state-dir>/config.json`, keys named like the flags). A flag overrides the file. `rtc-node --help`
lists them all:

- **Access:** `ws-listen`, `token`, `admin-token`, `allow-origin`.
- **Network:** `port`, `listen`, `external-ip`, `external-addr`, `dns`, `dns-server` (name
  servers for `/dns` addresses instead of the system's, repeatable; for systems without
  `/etc/resolv.conf`, such as Android), `hole-punching`,
  `idle-timeout-secs`, `upnp` (router port mappings), `mdns` (peers on the local network),
  `mesh-peers` (peers to stay connected to, default 6).
- **Relay use:** `auto-relay`, `reservations`, `bootstrap`.
- **Relaying for others:** `is-relay` (unset: while a public IP address is confirmed; `true`:
  always; `false`: never) plus its limits (`max-circuit-bytes`, `max-circuit-secs`,
  `max-circuits`, `max-circuits-per-peer`, `max-reservations`, `free-allowance`,
  `pow-bytes-per-hash`, `max-pow-bytes`). `relay-family-key`: the operator's family key file,
  created if missing (default `<state-dir>/family.key` if it exists); copy it to the operator's
  other relays. `replicate` (default on) serves replicator streams
  while relaying; `replicate-rate` caps their bytes per second to subscribers (default unlimited).
  `onion-relay` (default on) pipes connections to onion addresses for browsers while relaying
  (see *Onion relay*).
- **Browsers:** `nodetrust` (default on, never in onion-only mode), `nodetrust-issuer`,
  `wss-listen` (default `/ip4/0.0.0.0/tcp/4443/tls/ws`). See *Secure websockets*.
- **Tor** (always on: every node hosts an onion service and dials onion addresses as the last
  resort): `onion-only`, `onion-port`, `tor-config`. The old `tor` option is accepted and ignored.
- **Lag watching:** `probe`, `report`, `collector`. See *Lag reports*.

## Secure websockets

Browsers can only dial `/tls/ws` with a CA-signed certificate. Once a node has a confirmed
public address, it uses [nodetrust](https://github.com/mkg20001/rust-libp2p-nodetrust): proof
servers vouch for the IPs they see it at, and the issuer (by default
`/dns4/issue.nt.libp2p-nodetrust.dev/tcp/25893/p2p/12D3KooWLXaMncRkTG9GtCMLnUsTRw1A6VVZoWDqK6XGSKMFGgoC`)
gets it a certificate for `ip4-1-2-3-4.nt.libp2p-nodetrust.dev`, `ip6-….nt.libp2p-nodetrust.dev`
and friends. The node serves `/tls/ws` with it on `wss-listen` (by default port 4443 on IPv4 and
IPv6) and adds `/dns4/<name>/tcp/<port>/tls/ws` (`/dns6` for IPv6 names) to its external
addresses, so it's in the node's record and hint. It also announces them on nodetrust's
gossipsub topic `_nodetrust_discovery_v2`, and adds the addresses others announce there.
Certificates renew in place once less than a third of their lifetime is left, and right away
once none of their names is for an IP of ours (we moved); until then the names are withdrawn. Every node also
listens on and dials plain `/ws`.

Browsers run `@libp2p-rtc/web` (`web/`): the same node, compiled to wasm, dialling only
websockets and reached through relay circuits. Its default bootstrap relay is the public relay's
`/dns4/ip4-65-21-82-174.nt.libp2p-nodetrust.dev/tcp/4443/tls/ws/p2p/…`.

## State dir

| file | contents |
|---|---|
| `config.json` | settings (see *Configuration*), also written by the admin API |
| `identity.key` | protobuf-encoded libp2p keypair |
| `family.key` | optional: the relay operator's family key, protobuf-encoded (see `relay-family-key`) |
| `ledger.json` | credit balances (`Ledger`), saved on change and on shutdown |
| `trust.json` | whom the user trusts to judge relays: peer id → weight (1 to 100; 0 distrusts) |
| `relays.json` | known relays: addrs, limits, load, family, last seen, last reachable, recent failures, score, blocked; when we last had a connection to a public address |
| `nodetrust/` | the nodetrust certificate (`cert.json`) and its key (`tls.key`) |
| `peers.json` | the last 64 peers we were connected to (at most 2 per subnet) and their addresses (`PeerBook`), to rejoin through |
| `addrs` | with public addresses: dialable addresses, one per line (for relay operators) |
| `tor/` | Arti state: Tor guards, directory cache, the onion service's key |
| `probes.jsonl` | the lag probes of the last week, one JSON object per line (see *Lag reports*) |
| `reports.json` | lag reports not sent yet (two days at most) |

## Lag reports

Every native node but an onion-only one measures how it reaches other peers, and sends the
results to the lag collector (`collector/`). The collector shows network-wide figures:
- round-trip and connect times by path;
- how often hole punching works;
- each relay's health.

The setting `probe` turns the probes off, and `report` turns sending them off. The admin UI's
*Lag* section shows the probes.

**Probes.** Every 15 minutes, with random jitter, a node probes 2 random peers it knows but isn't
connected to, its "buddies".
- **Protocol:** `/libp2p-rtc/probe/1`, on a raw stream. The prober sends `u32 count` (at most 32)
  and `count` pings of `u64 seq, u64 µs`, which the buddy echoes. Then it sends `u32 len` (at most
  256 KiB) and `len` bytes, which the buddy answers with `u32 len`. Integers are big-endian.
- **Buddy side:** a buddy takes one probe per peer every 10 minutes and resets any other stream.
  Browser nodes answer probes, but don't probe.
- **Measured:**
  - the time to connect;
  - the path: `direct`, `relayed`, `punched` (a relayed connection that hole punching made
    direct) or `tor`;
  - for relayed connections, the relay's peer id;
  - the median and p90 round trip, and the share of pings lost;
  - the burst's throughput;
  - or the failure: `unreachable`, `refused`, `unsupported`, `timeout` or `reset`.

**Reports.** Once an hour, a node sends that hour's probes as one JSON report:

```json
{"v":1,"reporter":[16 random bytes],"hour":492103,"version":"1b03c4c","nat":"cone",
 "probes":[{"path":"punched","relay":"12D3KooW…","connect_ms":812,"rtt_median_ms":31.5,
            "rtt_p90_ms":40.0,"loss":0.0,"throughput_kbps":9000,"error":null}],
 "pow":1234567}
```

**What a report holds, and what it doesn't:**
- `reporter` is random, and changes every UTC day and every restart. It's there so the collector
  can count reporters.
- `hour` counts hours since the Unix epoch. No time is finer than that.
- `version` is the node's build. `nat` is `public`, `cone`, `symmetric` or `unknown`.
- A report never holds a peer id, an address or an onion address. The one exception is relays'
  peer ids: relays are public infrastructure.
- Only the prober reports. The buddy keeps nothing, so the collector can't pair two reports into
  "who probed whom".

**Proof-of-work.** The report's SHA-256, `pow` included, must start with as many zero bits as the
collector asks for (22 by default). `pow` is the counter that gets it there.

**Sending.**
- Each report goes to the collector's onion service on port 7701, over a Tor circuit of its own,
  so neither its IP nor anything that links it to other reports leaves the node. The `collector`
  setting names the onion service; the default is the public collector.
- **Wire:** the node sends `u32 len` and the report. The collector answers two bytes: a verdict
  and the difficulty it requires now. Verdicts: 0 accepted, 1 malformed, 2 proof-of-work too
  weak, 3 out of time (older than 48 hours, or from the future), 4 duplicate.
- A node seals the report again for a "too weak" verdict, and drops the report on any other
  answer.
- Reports that couldn't be sent wait in `reports.json` for up to 48 hours.

**The collector** keeps every probe for 30 days and hourly figures for good. Its dashboards show
medians and percentiles, so a few made-up reports barely move them. A build is only shown for
hours in which at least 3 reporters ran it.

## Example

```
→ {"id":1,"op":"hello","version":1}
← {"id":1,"ok":{"peerId":"12D3A…","hint":"rtc1.CiQIARIg…","limits":{"maxMessage":16777216,"window":16,"windowBytes":4194304}}}
→ {"id":2,"op":"register","protocol":"/spore/radio/1"}
← {"id":2,"ok":{}}
→ {"id":3,"op":"open","peer":"12D3B…","protocol":"/spore/radio/1","hint":"rtc1.…"}   // hint optional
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
