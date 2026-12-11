# Lag watching: probes between random peers, an anonymous collector

Every native node regularly measures how well it reaches a few random peers: the "buddies". It
reports the results, without its identity, to a collector app, which shows how the network
performs:
- connect time and round-trip time (RTT) per path type;
- how often hole punching works;
- each relay's health.

## Goals and non-goals

- **Goal:** see regressions and bad relays network-wide, from real NATs and real paths, without
  waiting for user reports.
- **Goal:** a lag view in each node's admin UI, built from the same measurements.
- **Goal:** the collector learns nothing that identifies a node or links its reports across days.
- **Non-goal:** passive measurement of app channels such as call media. A later phase could use
  the same report format for it.
- **Non-goal:** browsers reporting. They have no Tor, so the collector would see their IP.
  Browser nodes answer probes, but don't report.

## Phase 1: probes and the local lag view

**Protocol `/libp2p-rtc/probe/1`**, on raw streams (`open_raw` / `accept_raw`):

- The prober sends `u32 count`, then `count` pings. Each ping is `u64 seq` and `u64 t`, the
  sender's clock in µs. The buddy echoes each ping as it arrives. Then follows one throughput
  burst: `u32 len` and `len` bytes, which the buddy answers with `u32 len` once it has read them.
- **Buddy side:** native and browser nodes answer by default. Each peer gets at most one probe
  every 10 minutes and at most `count = 32` pings and a 256 KiB burst; anything more resets the
  stream. Onion-only nodes neither answer nor probe, because timing would give them away.

**Prober:**
- Every 15 minutes, with random jitter so nodes don't probe in step, it picks 2 buddies.
- They're picked at random from the peers that list `/libp2p-rtc/probe/1` in identify: from the
  PeerBook, the gossipsub mesh, the DHT routing table, and the relays' PEX answers.
- It never picks a peer it already has a connection to, so the measurement includes connect
  time. That rule applies to new connections only; relays can still be buddies.
- For each buddy, it measures:
  - `connect_ms`: from the dial to the established connection;
  - `path`: `direct`, `relayed`, `punched` (a relayed connection DCUtR upgraded within 30 s) or
    `tor`;
  - `relay`: the relay's peer ID, if a relay carried the connection;
  - `rtt_ms`: median and p90 over the 32 echoes, plus `loss`, the pings without an echo within
    5 s;
  - `throughput_kbps`, from the burst;
  - `nat`: our own class (public, cone or symmetric), from AutoNAT and the hole-punch results;
  - `error`: `unreachable`, `refused`, `timeout` or `reset`, when the probe failed.
- **Cost:** a relayed probe spends relay credit of about 300 KiB. Probes skip relays where we
  owe credit, and the dial backoff keeps buddies that are gone from being redialed.

**Local storage and view:**
- Results go into a ring buffer in the state dir, `probes.jsonl`, holding 7 days.
- The admin API gets `GET /admin/probes`, and the admin UI a "Lag" section: RTT and connect
  time over time, split by path type.
- **Config:**
  - `--probe <on|off>`, default on;
  - `--probe-interval`, default 15 min;
  - `--probe-buddies`, default 2;
  - the same as settings in the admin UI.

**Tests:**
- Loopback: two nodes; a probe over a direct path and one through a relay returns sane numbers.
- The buddy limits: a second probe within 10 minutes is reset.
- Picking skips peers we're connected to and onion-only peers.

## Phase 2: reports

**What a report holds:**

```
Report {
  v: 1,
  reporter: [u8; 16],      // random; new each UTC day and after each restart
  hour: u32,               // hours since the Unix epoch; no finer timestamps
  version: String,         // rtc-node's build (commit), to tell regressions apart
  nat: "public" | "cone" | "symmetric" | "unknown",
  probes: [ { path, relay?, connect_ms, rtt_median_ms, rtt_p90_ms, loss, throughput_kbps, error? } ],
  pow: u64,                // see below
}
```

**Never in a report:**
- our own or a buddy's peer ID;
- addresses or ports;
- onion addresses;
- timestamps finer than the hour.

Relay peer IDs are included: relays are public infrastructure, and per-relay health is one of
the main things to show.

**Only the prober reports.** The buddy side records nothing to send. If both sides reported, the
collector could pair the two reports by hour and numbers, and so learn who probed whom.

**Proof-of-work, so that made-up reports cost something:**
- The work is hashcash over the report itself: SHA-256 of the encoded report, `pow` included, must have `difficulty` leading zero bits. It reuses `metering`'s `leading_zero_bits`.
- It is self-issued, so there's no round trip. It can't be bound to a challenge either, because
  challenges carry peer IDs.
- `difficulty` starts at 22 bits, about a second on a laptop, once per batch. The collector
  publishes the value it requires, and nodes read it from its answer.
- The collector rejects duplicates by digest, and reports older than 48 hours.

**Sending:**
- Once an hour, again with random jitter, the node sends the hour's results as one report to the
  collector's onion service.
- **Transport: a raw Arti stream, not libp2p.** A libp2p connection would show our peer ID, and
  even a fresh key per report would cost a whole swarm. The node opens a `DataStream` to
  `<collector>.onion:7701` through `Tor::isolated()`, so it gets its own circuit. It sends a
  length-prefixed JSON report; the collector answers with a status byte and the
  difficulty it requires.
- If Tor isn't ready, or the collector is down, the report is kept and sent later, for up to
  48 hours.
- **Config:**
  - `--report <on|off>` (default: open question 1);
  - `--collector <onion address>`, with the public collector compiled in as the default, like
    `BOOTSTRAP_RELAYS`.
- **Documentation:** a "Lag reports" section in `PROTOCOL.md`, saying exactly what is sent.

**Tests:**
- The report encodes and decodes, and solving then checking the PoW works.
- A report with a finer timestamp, a peer ID, or a field it doesn't know is rejected by the
  collector's parser. Its schema is strict.
- Sending over a loopback TCP stream. The transport takes any `AsyncRead + AsyncWrite`, so tests
  need no Tor.
- An ignored live test sends over a real onion service.

## Phase 3: the collector app

**Layout:**
- `collector/`, a workspace member with the binary `rtc-collector`.
- It uses the library's `Tor` handle for its onion service. The onion key lives in its state
  dir, so the address stays the same across restarts.

**Intake:**
- It reads reports from onion streams and checks size (at most 64 KiB), schema, PoW, age and
  duplicates.
- It stores what passes. Everything rejected is only counted, per reason.

**Storage: SQLite (`rusqlite` with the bundled feature).**
- The `probes` table keeps one row per probe for 30 days.
- The `hourly` table keeps aggregates per hour, path, relay, NAT class and version, for good:
  count, median, p90, loss and hole-punch rate.

**Dashboards:**
- Served by axum on HTTP, which a proxy can put on a public name. The pages are static, and the
  charts SVG rendered on the server, like the connection graph, so there's no JavaScript chart
  library.
- **Overview:** reports per hour; median and p90 RTT and connect time per path type; the
  hole-punch success rate.
- **Relays:** for each relay seen, how often it carried probes, the connect time and RTT through
  it, and how often it failed.
- **Versions:** the same numbers split by build, to spot a regression after a nightly.
- **Data:** `GET /api/hourly?from=&to=` as JSON.
- **Outliers:** medians and percentiles everywhere, so a few made-up reports don't move a chart.
  The collector can raise the PoW difficulty if spam shows up.

**Deployment:**
- A NixOS module, `nixosModules.collector`, with a host config in `free-network-nixos-infra`,
  deployed with the usual procedure.
- A Docker image next to rtc-node's, built from the same binaries.
- Docs: `collector/README.md`, and a link from the Pages site to the public dashboard.

**Tests:**
- Intake over loopback streams: a valid report is stored, and a bad PoW, an old report, a
  duplicate or a report over the size limit is rejected.
- Aggregation over a fixed dataset.
- The dashboard renders with no data and with data.

## Phase 4: rollout

1. Phase 1 ships with probes on: the local view is useful by itself and sends nothing.
2. The collector is deployed, and its onion address compiled into a nightly.
3. Phase 2 ships with reports on as decided in question 1. The release notes and the admin UI
   say what is sent, with a link to the `PROTOCOL.md` section.
4. Spore and the browser SDK need no changes. Spore's built-in node follows its settings, and
   Spore could show the setting.

## Privacy, in one place

| The collector could learn… | …but it doesn't, because |
|---|---|
| who reports | no peer ID; the random ID changes daily |
| where from | Tor, on a circuit of its own; no IP, no addresses in the report |
| who probed whom | buddies aren't named; only the prober reports; times are hourly |
| a node's history | IDs rotate daily, and after restarts |
| a node from rare traits | only classes are reported: path, NAT class, build |

**What remains, and is accepted:**
- Relays are named.
- A node that is the only one on a rare build can be picked out within one day. The fix is to
  report only builds at least N nodes report, which the collector can decide when it shows them.

## Decisions

1. **Reports are on for every node by default**, relays and everyone else. `--report false`
   turns them off, and so does onion-only mode.
2. **The dashboard is public.** It runs on the prod host behind the Cloudflare tunnel; the
   hostname is set in the tunnel's ingress.
3. **The collector runs next to the prod relay**, on `freenet-prod-mkg`
   (`services.rtc-collector`).

## Where the build differs from this plan

- **Reports are JSON, not CBOR.** They're small, and JSON matches the rest of the node's formats
  (metering uses it too). A strict schema (`deny_unknown_fields`) rejects any field the format
  doesn't name.
- **No Docker image for the collector** yet: it's deployed with Nix. It can be added next to
  rtc-node's image if someone else wants to run one.
- **The local store is two files**, `probes.jsonl` and `reports.json`, with the outbox in its own
  file, rather than one ring buffer.
