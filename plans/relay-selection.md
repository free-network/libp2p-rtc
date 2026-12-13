# Relay selection: diversity, families, load, tests, trust weights, learned ranking

Nodes pick relays by credit, then RTT (`autorelay::rank`), plus the trust standing from
`plans/trust.md`. This plan takes six ideas from I2P and Freenet, checked against their source:

1. **Subnet diversity:** don't put your eggs in one /16.
2. **Operator families:** relays run by one operator say so, and aren't used together.
3. **Load in announcements:** relays say they're nearly full before they start refusing.
4. **Active tests:** a node tests its own reservations, so it can blame the relay when they fail.
5. **Trust weights:** the user's own word beats a friend's; local opinions stay local.
6. **Learned ranking:** rank relays by what they're predicted to deliver, not RTT alone.

Sources (shallow clones, December 2026):

| project | repo @ commit | read |
|---|---|---|
| I2P (Java router) | `github.com/i2p/i2p.i2p` @ `c4102e7` | `router/java/src/net/i2p/router/…` below |
| Freenet (freenet.org, Rust) | `github.com/freenet/freenet-core` @ `50ebd68` | `crates/core/src/ring/location.rs`, `crates/core/src/router.rs`, `router/isotonic_estimator.rs` |
| Freenet Web of Trust (Hyphanet plugin) | `github.com/hyphanet/plugin-WebOfTrust` @ `830a28c` | `src/plugins/WebOfTrust/WebOfTrust.java` |

## 1. Subnet diversity

**Today.** The `PeerBook` keeps 64 peers and evicts the stalest; `/pex/2` brings 16 from each
peer it asks. The `RelayBook` takes every valid announcement. Autorelay holds 3 reservations on
the best-ranked relays, and a replicate stream (`Publication::replace`) takes relays in ticket
order. Nothing looks at addresses, so one first contact can fill a newcomer's books with its own
nodes (an eclipse attack), and the 3 reservations or a ticket's 2 relays can all sit in one rack
and fail together.

**What they do.**
- I2P won't use two routers whose addresses share a /16 in one tunnel
  (`TunnelPoolSettings.DEFAULT_IP_RESTRICTION = 2 // class B (/16)`). `util/MaskedIPSet` builds a
  peer's set of groups: every address masked to N bytes (doubled for IPv6, so /32), *every port*
  (`"p" + port`: "routers with a common port may be run by a single entity with a common
  configuration") and the declared family (§2). Two peers clash if their sets intersect. Tests
  on one host turn it off (`i2np.allowLocal`).
- I2P's Sybil analysis (`sybil/Analysis.java`, local only, run daily) adds points for peers
  sharing a /24 (4) or /16 (0.25), an IPv6 /64 (2) or /48 (0.5), and blocks peers past 50
  points for a week.
- Freenet derives a peer's ring location from its address with the last IPv4 byte masked (/24),
  or the first three IPv6 segments (/48) (`Location::deterministic_loc`), so one host can't
  choose where it sits. Loopback mixes in the port so simulations still work. It maps
  IPv4-mapped IPv6 (`::ffff:a.b.c.d`) back to IPv4 first: without that the port leaked into the
  hash and one host got a fresh location per port.

**Plan.**
- `fn groups(addrs) -> BTreeSet<Group>` in `src/discovery.rs`: each public IPv4 address masked
  to /16, IPv6 to /32 (I2P's numbers; Freenet's finer ones fit a ring position, not a pick of 3
  among dozens), IPv4-mapped IPv6 as IPv4; DNS names by name; plus the relay's family (§2).
  Loopback, private, link-local and onion addresses give no group, so they never clash: the
  loopback tests and LAN setups keep working, and onion-only relays are left alone. A peer
  known only by circuit addresses has no group of its own.
- **Reservations:** autorelay skips a candidate whose groups meet those of a relay it already
  holds, unless no other candidate is left (then it takes it and logs which rule it broke,
  as with a failing relay today).
- **Replicate:** `Publication::replace` and `add_mirrors` apply the same rule to a stream's
  links, so `relays: 2` gives two relays that don't fail together.
- **PeerBook:** at most 2 peers per group; past `REMEMBER`, eviction takes the stalest peer of
  the most crowded group, not the stalest overall. A `/pex/2` answer adds at most 2 peers per
  group.
- **RelayBook:** at most 4 relays per group learned from announcements; bootstrap relays and
  relays we reached ourselves don't count against it.
- **Mesh:** among candidates of one kind (LAN, public, relayed), dial ones in groups the mesh
  doesn't have yet first.
- Tests: `groups` (masks, mapped IPv6, private addresses), and `rank`/the reservation pick with
  relays faked into one /16 next to one elsewhere.

## 2. Operator families

**Today.** An operator running several relays (the bootstrap set) has no way to say so.

**What I2P does.** A router publishes options `family`, `family.key` and `family.sig`: a
family key, shared by the operator's routers, signs the family name followed by the router's
hash (`crypto/FamilyKeyCrypto.sign`). Peer selection treats a family like a shared subnet. The
sybil analysis *subtracts* points for a declared family (-10, -40 if it verifies), so honest
operators gain by declaring. `MaskedIPSet` uses the family name without checking the signature,
with a TODO asking whether that matters.

It does: whatever selection avoids can be claimed. A malicious relay that claims the bootstrap
operator's family name makes every node holding a reservation on it avoid the real bootstrap
relays.

**Plan.**
- `family: Option<Family>` in the signed `Announcement`, `Family { key: <protobuf-encoded public
  key>, sig: <signature by that key over "libp2p-rtc-family" ‖ relay PeerId bytes> }`. A family
  whose signature fails counts as none. The group is the key's peer id, which the admin UI shows;
  no name (nothing needs one).
- `Config::relay_family: Option<Keypair>`; rtc-node's `relay-family-key` names the key file and
  creates it if missing (default `<state-dir>/family.key` if it exists). The operator copies the
  key to each relay.
- Diversity (§1) treats a family like a subnet.
- Old relays send no field; serde defaults it, and old nodes ignore the new field (the signature
  covers the payload bytes, not the struct).

## 3. Load in announcements

**Today.** A relay announces limits, not how full it is. A node learns a relay is full when it
refuses, and trust phase 1 scores that refusal 0.5 (`Bad::Refused`: "could be load").

**What I2P does** (proposal 162, since 0.9.58, `Router.java`): routers publish capability `D`
(moderate congestion) or `E` (severe). `E` at more than 90% of max participating tunnels, `D`
past 80%; `D` at 93% of outbound bandwidth "because transports now reject incoming over 95%, so
publish a little lower than that". Tunnel selection skips `E` routers
(`TunnelPeerSelector.DEFAULT_EXCLUDE_CAPS`); `CapacityCalculator` lowers a `D` router's
capacity, and treats an `E` published more than 30 minutes ago as `D`, since it may be stale.

**Plan.**
- `load: Load` in the `Announcement`: `None`, `Moderate` past 80% and `Severe` past 90% of any
  limit (reservations, circuits, replicate streams, replicate queue memory). Back down only
  below 70% and 80%, so the level doesn't flap.
- A relay re-announces as soon as its level changes, within the existing 10 s floor between
  announcements, since each one floods the network.
- `rank`: `Severe` relays get no new reservations or streams (held ones stay); `Moderate` ranks
  after every unloaded relay with the same failing/demoted standing. A `Severe` announcement
  older than 5 minutes (5 announcement rounds) counts as `Moderate`.
- Trust: a refusal from a relay whose latest announcement said `Severe` scores nothing. One that
  said `None` keeps scoring 0.5. A relay that stays `Severe` to refuse without penalty just
  never gets picked.
- The relay exchange passes the same announcements on, so it carries `load` too.

## 4. Active tests

**Today.** Trust phase 1 doesn't score failing circuits or dropped replicator frames: from one
node they look the same as an offline peer or a slow reader (`plans/trust.md`, phases).

**What I2P does** (`tunnel/pool/TestJob.java`): every tunnel is tested for its whole lifetime by
sending itself a message through it and one of its other tunnels.
- Every 40 s plus up to 13 s at random.
- Inbound tunnels that carried data in the last 40 s are skipped: "obviously working", and busy
  tunnels drop test messages, which would be false failures.
- Deferred while the router's own job lag is over 3 s.
- Timeout: 2.5 s per hop plus 3× the router's own average send delay, "to prevent congestion
  collapse".
- A pass credits every hop's profile (`tunnelTestSucceeded`). A failure fails the tunnel (the
  pool builds another; a first-hop failure blames that peer) and blames the other tunnel used.

The point to copy: the router is at both ends, so a failure points at the path.

**Plan, circuits (`/libp2p-rtc/relay-test/1`, request-response, CBOR).**
- Node A, holding a reservation on R, asks a helper H: a peer A is directly connected to, not R,
  in another group (§1) if possible. The request: `{ circuit: /…/p2p/R/p2p-circuit/p2p/A, nonce }`.
- H dials the circuit address (even while connected to A directly), opens a test stream, writes
  the nonce and 64 KiB, and answers A over the direct connection: `ok`, `refused` (R said no) or
  `unreachable` (H couldn't reach R).
- A checks that the nonce and bytes came in on a connection relayed by R. If H says `ok` or
  `refused` while A's reservation still stands and nothing arrived, R is at fault
  (`Bad::Failed`). Arrived means good. `unreachable` gives no verdict (H's network).
- Rate limits: H dials only circuit addresses that end in the asker's own id, so it can't be
  aimed at anyone else, and at most once per (asker, relay) every 10 minutes.
- When: each held reservation every 10 minutes plus up to 3 at random. Skipped if an inbound
  circuit came through R in the last 10 minutes (I2P's rule) and while the node counts itself
  offline. Timeout: 10 s plus 3× the RTTs to H and R.
- Hole punching may then turn the test connection direct. The nonce goes first, so that's fine.

**Plan, replicator.** A publisher with 2 or more relays briefly subscribes to its own stream
through each of them (a canary: 30 s every 10 minutes; it has the key and throws the frames
away). Frames the canary on R misses but the canary on another relay gets count against R.
Frames both miss are our side's fault. Audio streams are small enough that the extra download
doesn't matter.

Both feed `RelayScore`: a pass is a good event, a fault `Bad::Failed`. Built, it closes the gap
trust phase 1 names; update `plans/trust.md` then.

## 5. Trust weights

**Stay local.** I2P's peer profiles (`peermanager/ProfileOrganizer`, `CapacityCalculator`) and
its sybil analysis are never published. Each router judges peers from its own measurements, as
our layer 1 does. Freenet's WoT publishes every identity's trust list, so anyone can read who
trusts whom. Our trust exchange shows edges only to peers that prove they trust us. Keep both
as they are.

**What the WoT plugin computes** (`WebOfTrust.computeScoreValue`): if the tree owner trusts an
identity directly, that trust *is* the score, and nothing else counts. Otherwise the score is
Σ trust × capacity / 100 over everyone who trusts it, with capacity by rank (distance):
100, 40, 16, 6, 2, then 1. An identity with negative trust hands down no rank.

**Finding.** `Wot::weights` (`src/wot.rs`) takes the *max* of a peer's direct and second-hop
weights. If a user trusts X at 10 and a fully trusted friend trusts X at 100, X counts 0.5: the
friend outranks the user on the user's own node. Plan:
- A direct edge sets the weight outright; second-hop weights count only for peers without one.
- Allow weight 0 ("don't count this peer"): local only, never signed or shared, since sharing
  would publish a negative opinion. With the rule above it overrides a friend's edge.
- Keep the max over second-hop paths: summing them as the WoT does would let many weakly
  trusted peers add up, and layer 3 already sums flags across flaggers.
- Keep the product with 0.5: close to the WoT's 40 at rank 1, and it also respects the friend's
  weight.
- Test: extend `edges_check_out_and_weigh_up_to_two_hops` with a low direct edge next to a high
  second-hop one, and a 0 edge.

## 6. Learned ranking

**What freenet-core does** (`router.rs`, `router/isotonic_estimator.rs`). Per routing choice it
predicts three things for each candidate peer: failure probability, time until the response
starts, and transfer speed.
- Each starts as a global isotonic regression (`pav_regression`) of outcome against ring
  distance, adjusted per peer by an EWMA (α = 0.1, about a 7-event half-life). It keeps 500
  points.
- Cost: `expected_total_time = t_start + mean_size / speed + t_start × p_fail × multiplier`
  (plus a loss cost). The lowest cost wins.
- Until it has 50 events it ranks by distance alone. The threshold was 200, "effectively
  unreachable".
- It scores the 25 closest peers. It used to score 5, until telemetry showed that hid
  subscribers from 63% of failing GETs. Every decision is recorded (`RoutingDecisionInfo`) for
  that telemetry.
- `router.rs` and its submodules run to about 18,000 lines.

**Today.** `rank` sorts by (failing or broke or demoted, credit left, RTT, last reachable). RTT
stands in for what matters: does the reservation hold, how fast do circuits and replicate
streams move.

**Plan, in steps, each only if the one before shows a need:**
1. **Record decisions.** For each reservation or stream placement, record the candidates, their
   rank keys, the pick and how it went (held how long, bytes/s), in the admin API, like
   freenet's `RoutingDecisionInfo`. Lag watching's relay health already gives network-wide
   figures to compare with.
2. **Per-relay EWMAs** (α = 0.1) of reservation success (attempts and §4 tests), circuit
   throughput (the bytes metering counts for receipts, over time), and replicate delivery (§4
   canaries). With fewer than 5 samples, a relay gets the average of relays with similar RTT.
3. **Rank by predicted cost** in place of RTT: `rtt + p_fail × retry_cost + size / throughput`,
   with `size` the node's mean circuit size. Credit stays the first key: a relay we can't pay
   is no use however fast. Load (§3) and standing stay above cost.
4. **Isotonic prior** over RTT only if step 1's data shows RTT predicts throughput better than
   the plain average does. PAV over a few dozen relays is a short function; no new crate.

## Order

Status: §5, §1–3, §4 and §6 step 1 built (decisions record outcomes, how long picks held, and
the bytes and bytes/s each relay carried for us since). §6 steps 2–4 wait for that data.

1. §5: small, local, a bug fix.
2. §1 and §2–3 together: one change to the announcement (`family`, `load`) and the books.
3. §4: the relay-test protocol and replicator canaries; then update trust phase 1.
4. §6 step 1; the rest only if its data asks for it.

Each step updates PROTOCOL.md (announcement fields, the relay-test protocol), DESIGN.md (*Relay
discovery*, *Mesh*), the contributor deck and `plans/trust.md` in the same change, per
AGENTS.md.

## Not taken

- I2P's port rule (same port, same operator): I2P routers pick random ports, but public relays
  here are configured with conventional ones (4001, 443 for `/tls/ws`), so it would make
  unrelated operators clash.
- Freenet's whole router: its size is the warning. Start with records and EWMAs.
- I2P's automatic sybil blocking by points: §1's caps limit how far crowding goes without
  banning anyone, and banning on address alone would hit carrier-grade NAT users.
