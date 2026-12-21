# Chaos lab: 25 nodes, bad networks, checked invariants

Today's end-to-end coverage is `nix/vm-test.nix`: 7 VMs and one happy-path transfer per
scenario. The `tests/` suites run on loopback. Neither keeps channels and replicator streams
running while the network misbehaves. That is where the recent bugs were: a write hung on a dead
connection (9348edc), and a slow client let a peer fill a buffer (58cead2).

The lab runs 21 rtc-nodes and 4 browser nodes behind assorted NATs, and keeps real traffic
flowing between them. A seeded schedule injects network and process faults. An oracle checks
every message, and the nodes' own flow counters, afterwards. Every night it writes a report that
someone can act on without rerunning anything.

## Goals and non-goals

- **Goal:** find bugs in channel resumption, flow control, receive credit and replicator
  failover under loss, latency, partitions, NAT rebinding and relay death, for native nodes and
  browsers alike.
- **Goal:** a failure arrives as a finding someone can act on. It comes with what broke, between
  whom, under which faults, the logs and packets around it, the command that replays it and the
  smallest fault schedule that still triggers it.
- **Goal:** an oracle with a global view, so we know about every bug instead of only the ones
  that crash.
- **Non-goal:** performance benchmarking. Numbers are recorded and trends flagged, but a pass is
  decided by the invariants.
- **Non-goal:** Android, and browsers over `wss`/nodetrust. Browsers here use plain `/ws`
  (below); a lab nodetrust issuer is a follow-up.

## Platform: one VM, 25 network namespaces

25 NixOS test VMs need more than 13 GB at 512 MB each, plus minutes of boot. They also give no
better fidelity, because every fault is a `tc`/`nft` rule anyway. Instead:

- `nix/chaos.nix` is a `runNixOSTest` with **one VM** (4 vCPU, 12 GB, to fit a 16 GB GitHub
  runner; the size is checked in step 1).
- Inside it, every node, router and NAT is a network namespace wired with veth pairs and bridges.
- Units, all with `NetworkNamespacePath=/run/netns/<name>`, which gives each node a journal,
  `systemctl kill` and cgroup limits for free:
  - `rtc-node@<name>` for native nodes;
  - `chaos-agent@<name>` for the workload;
  - `chaos-browser@<name>` for a browser node.
- Chutney runs in the WAN namespace, and every node's `--tor-config` points at it. Tor is
  always on, so without this, 21 Arti clients would retry the real network.
- The lag collector isn't in the lab: nodes send their reports over Tor, which isn't worth the
  load here. Opens per NAT class (success and time) are the path-health signal instead.
- Known limits: the namespaces share one kernel clock, so clock skew needs `libfaketime` per
  unit. Contention for the shared CPU is itself noise, so CPU starvation is a deliberate fault
  (cgroup `CPUQuota`), not an accident.

Runs:
- `nix build .#checks.x86_64-linux.chaos`, with `CHAOS_SEED` and `CHAOS_SCENARIO` passed through
  `nix run .#chaos -- --seed … --scenario …`, which is the replay command printed in reports;
- `driverInteractive` for poking at a run;
- soaks on reagent-test.

## Topology (25 nodes)

```
                    WAN bridge (198.51.100.0/24) + chutney + signal + collector
  ┌──────┬──────┬──────────┬──────────┬────────────┬────────────┬─────────┐
  R1-R3  P1-P3  NAT-cone   NAT-cone   NAT-sym      CGNAT        NAT-tcponly  (+ Tor)
  B1            C1 C2      C3 C4      S1-S3 B3     └ home NAT   U1 U2 B4
                (shared)   (shared)                  D1 D2
                C5 B2
```

| nodes | network | what it exercises |
|---|---|---|
| R1–R3 | public relays (`--is-relay`, replicate on). R2 has a small circuit quota; R3 also runs the onion relay | circuits, metering, replicator, mirrors, failover between relays |
| P1–P3 | public, no NAT | direct paths and the QUIC→TCP choice |
| C1–C5 | full-cone NAT; C1+C2 and C3+C4 share a NAT | hole punching, hairpin traffic, mDNS on the same LAN |
| S1–S3 | symmetric NAT (`random,fully-random`, as in vm-test) | relayed paths only |
| D1–D2 | double NAT (CGNAT → home NAT) | punching through two layers |
| U1–U2 | NAT that drops all UDP | QUIC dead, TCP/WebSocket only |
| T1–T3 | T1, T2 onion-only; T3 with its clearnet blackholed | Tor paths, the onion relay through R3 |
| B1–B4 | browsers: B1 public, B2 behind C5's cone NAT, B3 symmetric, B4 TCP-only and CPU-throttled | the web SDK: circuits only, the onion pipe, tab lifecycle |

That makes 3 + 3 + 5 + 3 + 2 + 2 + 3 + 4 = 25. Each node's `relays.json` is seeded with R1–R3.
Peer IDs are read from each node's admin API, and from each browser's `peer_id()`, into
`/run/chaos/peers.json`, which the workload and the oracle both read.

Every router namespace's WAN link gets a netem qdisc in each direction, so faults target one
node, one NAT or the whole WAN.

**How browsers reach relays.** `platform::browser_dialable` lets a loopback page dial plain
`/ws` only to loopback or to `.local`/`.localhost` names. So:
- each browser's page is served from 127.0.0.1 inside its own namespace;
- relays add `external-addr` `/dns4/r<n>.local/tcp/<port>/ws`;
- Chromium gets `--host-resolver-rules="MAP r1.local 198.51.100.11, …"`.

No certificates are involved. This is the same plain-ws path as `web/e2e`.

## Product change: flow counters (`/admin/flow`, `node.flow()`)

The oracle checks "bounded" directly, from counters the node reports, instead of inferring it
from RSS. The counters are useful in production too.

- **Library.** `Node::flow()` returns a snapshot:
  - per channel: peer, protocol, framing, unacked frames and bytes against the window (16 / 4
    MiB), frames received but not yet read by the app, and resumes so far;
  - per replicator stream on a relay: each subscriber's queued frames and bytes (cap 32 / 256
    KiB), plus the relay-wide queued bytes (cap 64 MiB);
- **rtc-node.**
  - `GET /admin/flow` returns that snapshot, plus per session: `recvCredit` on or off, and the
    credit outstanding per channel.
  - It is a separate endpoint so a 5 s poll stays cheap, unlike polling `/admin`.
- **Web SDK.** `node.flow()` returns the same snapshot, so browser nodes are checked the same
  way.
- **Docs.** PROTOCOL.md (*Admin API*), DESIGN.md (*Channels*) and the deck are updated in the
  same change.

## Workload

Two agents write one JSONL schema (`chaos/schema.md`), so a single oracle reads both. Each agent
is seeded with `seed ⊕ hash(name)` and logs every send, receive, open, end, error and resume to
`/run/chaos/<name>.jsonl`.

- **`rtc-chaos agent`** is in the new `chaos/` workspace crate, alongside `collector/`. It drives
  rtc-node over its WebSocket, as an app does, so `session.rs`, receive credit and the client
  protocol are under test. It reuses the client patterns of `tests/rtc_node.rs`
  (tokio-tungstenite is already in the lockfile).
- **`chaos/browser/agent.js`** is a Playwright script, run from the flake's `web` shell
  toolchain, that opens `chaos/browser/page.html`. That page loads `web/dist`, runs the same
  workload in the page, and hands records out through `page.exposeFunction`.

What runs:
- **Reliable channels.** Each node keeps message channels open to 3–5 random peers and replaces
  them as they end.
  - Each message carries `(sender, channel, seq, len, sha256)`.
  - Sizes are mostly small, with a tail up to 16 MiB.
  - Bursts are timed to fill the window.
- **Live channels** (`framing: "live"` / `sendLatest`). A 50 fps "audio" stream to 2 peers.
- **Raw streams** (native only). Bulk transfers with a hash at the end. A raw stream doesn't
  resume, so a break must end it with an error.
- **Replicator.** Three publishers: P1 with a mirror relay (`/replicate/2`), C1, and browser B1.
  Each stream has 6–8 subscribers across the NAT classes and the browsers, and subscribers join
  and leave all run long. Every stream has a header, so late joiners can be checked.
- **Slow clients.** Two agents read at 10 KB/s with `recvCredit: true`. One agent runs without
  receive credit, so the old ACK-on-write path stays covered. (The web SDK reads as messages
  come, so browsers can't be slow readers; B4 is CPU-throttled instead.)
- **Session churn.** Native agents drop the WebSocket now and then and reconnect. Browser agents
  reload the page, which is a fresh node with the same key.

## Fault catalogue

Faults are primitives in `nix/chaos/faults.py`. Each has an id, a target (node, NAT, relay or
WAN), a start, a duration and a heal. All of it is recorded in the timeline.

| class | faults | via |
|---|---|---|
| link quality | latency of 20–800 ms with jitter; reordering; loss at 1–30%, uniform and bursty (Gilbert-Elliott); duplication; corruption | `tc netem` |
| capacity | caps from 64 kbit to 10 Mbit; bufferbloat (a 10 s queue) | `tc tbf` / netem `limit` |
| MTU | link MTU 1280; PMTU blackhole (drop ICMP "frag needed") | `ip link`, `nft` |
| reachability | link flap of 1–30 s; a silent blackhole (drop, no RST) vs a refused connection (`reject with tcp reset`); one direction only; UDP blocked mid-session (QUIC → TCP) | `ip link`, `nft` |
| partition | WAN split in two halves, each with a relay; isolating a whole NAT; heal | `nft` on the WAN bridge |
| outages around the 60 s resume limit | 45 s, then 75 s | timed partition |
| NAT | rebinding (`conntrack -F` on the router); the client's IP changes (Wi-Fi → LTE: new address, new NAT) | `conntrack`, `ip addr` |
| process | SIGKILL; SIGSTOP for 30 s then SIGCONT (frozen, not dead); a graceful restart (the GOAWAY path); a relay killed mid-stream | `systemctl kill` |
| browser | tab frozen, then resumed; CPU throttled 6×; `context.setOffline`; a page reload | CDP `Page.setWebLifecycleState`, `Emulation.setCPUThrottlingRate`, Playwright |
| resources | CPU starved (`CPUQuota=5%`); a memory cap (`MemoryMax`, OOM); a full state-dir disk (small tmpfs); a low fd limit | systemd cgroup properties |
| relay economics | quota exhausted mid-transfer; credit running out; replicator limits lowered until FULL and the 64 MiB total are hit | `PATCH /admin/config` |
| time | clock skew of ±5 min on one node | `libfaketime` |
| Tor | the whole private Tor network frozen | `pkill -STOP tor` |

**Scheduler.**
- The seed makes a timeline: at most N faults at once (default 3), each from the catalogue with
  a weighted pick, a target and a duration.
- Every fault heals. After the last one, the network settles for 120 s with no faults, so
  liveness can be checked.
- `--only <fault ids>` replays a subset of a seed's timeline, which is what shrinking uses.

**Named scenarios** are timelines in `nix/chaos/scenarios/*.json`. A shrunk finding is saved in
the same format.
- the hung write after a silent close (9348edc);
- a slow client under receive credit (58cead2);
- a channel that resumes when a relayed connection is upgraded to direct, and the relay then
  dies;
- a replicator relay killed during the 30 s publisher grace;
- a slow subscriber, while the other subscribers' latency is measured;
- two nodes behind the same NAT, which must find each other over mDNS;
- a browser tab frozen past the resume limit while it publishes.

## Oracle: `rtc-chaos check`

The oracle merges every agent's JSONL, the fault timeline, the `/admin/flow` and `node.flow()`
samples (every 5 s), RSS samples and the journals. It writes the report (below), and it fails
the run on any violation.

| subject | invariant |
|---|---|
| reliable channels | Every message sent is received exactly once, in order, with a matching hash. If not, the channel ends with an explicit error event on both sides. Silent loss, duplicates or a hang are failures. |
| liveness | A channel stalled by a fault moves again within T (default 30 s) of the heal, unless the outage was past the resume limit. A channel cut by such an outage must end, not stay half-open. |
| live channels | received + skipped (SKIP frames) = sent; no reordering, no duplicates. |
| raw streams | complete with a matching hash, or an error; never a truncated success. |
| replicator | Per subscriber, seq only increases. Gaps happen only around faults or slow readers, and decryption never fails. A late joiner sees the header first. After its relay dies, a stream is heard again within T. The publisher's subscriber list matches the subscribers. The publisher's upload rate doesn't grow with the number of subscribers. |
| slow subscriber | It slows nobody: the p99 latency of the other subscribers stays within bounds. |
| flow bounds | From `/admin/flow` and `node.flow()`: unacked ≤ 16 frames / 4 MiB per channel; a subscriber queue ≤ 32 frames / 256 KiB; relay total ≤ 64 MiB; with `recvCredit`, outstanding credit ≤ the window. |
| memory | RSS stays under a cap. This is a backstop for buffers that the counters don't cover. |
| leaks | After the mesh check, each node's last flow snapshot has no channels left but other agents' late echo checks. |
| crashes | No `panicked` in any journal or browser console; no unexpected restart. |
| final mesh | After the settle, a sample of 100 random pairs, browsers included, each open a channel and echo 1 MiB. |

## Reports

Every run writes `$out/report/`. CI uploads it as the `chaos-report-<date>` artifact.

- **`index.html`**, one self-contained file that opens from the artifact zip:
  - **Verdict and replay:** the seed, the scenario, the commit, and the exact replay command.
  - **Findings, one per bug.** Violations are grouped by a signature: invariant, fault classes
    active, and the first error or panic location. 40 broken channels from one bug make one
    finding with 40 instances. Each finding shows:
    - a one-line statement ("C3→S1 `/chaos/rel/1`: seq 812–840 never delivered, no error
      event");
    - the nodes involved, their NAT class and path type at the time, and the relay in use;
    - the faults active within ±30 s, with their ids;
    - a chart of that channel over time: sent, acked and received seq, the flow counters, with
      fault bands drawn over it;
    - journal excerpts within ±30 s from both ends (debug for `libp2p_rtc`), and the browser
      console for browser nodes;
    - a link to the pcap from the namespaces involved: a `tcpdump` ring buffer, kept only for
      findings;
    - the reproduction status (below) and the shrunk scenario.
  - **Health:** hole-punch success per NAT class; connect time, RTT and recovery time after a
    heal (p50/p95); replicator failover times; peak flow counters per node. Each is compared
    with the previous night's report, and a regression over 25% is flagged even when nothing
    failed.
- **`report.json`**: the same data, for tooling and for the next night's comparison.
- **`findings/<signature>.md`**: one per finding, ready to paste into an issue. It holds the
  statement, the context, the replay command, and the shrunk scenario inline.
- **`scenarios/<signature>.json`**: the shrunk timeline. Copied into `nix/chaos/scenarios/`, it
  becomes a regression test.
- **`raw/`**: every JSONL, journal, flow sample and pcap, for digging deeper.

**What happens after a failing run:**
1. **Reproduce.** The seed is rerun once. The finding is marked *reproduced 2/2*, or *flaky 1/2*.
2. **Shrink**, for reproduced findings, within a 60-minute budget. Delta debugging over the
   timeline's fault ids (`--only`) finds the smallest set of faults that still triggers the same
   signature.

The CI job's step summary lists the findings and health regressions, and links the artifact.

## Nightly CI

- **Job `chaos`** in a new `.github/workflows/chaos.yml`, run on `schedule:` and on
  `workflow_dispatch` with a seed input.
- **Each night runs** every named scenario, plus one random timeline of about 20 minutes. Its
  seed comes from the date, so every night explores new ground and stays replayable. Then the
  reproduce and shrink steps above.
- **Last night's** `report.json` is fetched with `gh run download` for the trend comparison.
- **The job fails** on a finding, not on a health regression. Both are in the report.
- **Soaks:** a loop on reagent-test, random seeds for hours, writing the same report into
  dated directories.

## Build order

Each step is its own commit, with docs in the same change (AGENTS.md).

1. **Flow counters.** `Node::flow()`, `GET /admin/flow`, the web SDK's `node.flow()`, with tests
   in `tests/rtc_node.rs` and in the web e2e suite. PROTOCOL.md, DESIGN.md and the deck are
   updated in the same change.
2. **Lab skeleton.** `nix/chaos.nix` with the netns topology, `rtc-node@` units, chutney, signal
   and the collector. Check: all native nodes come up, with the expected path type per NAT class.
3. **Browser nodes.** `chaos-browser@` units, the `.local` relay names, the page and the
   Playwright agent. Check: each browser reaches a relay and opens a channel to a native node.
4. **`chaos/` crate, native agent,** and the shared JSONL schema.
5. **Oracle and report** (`rtc-chaos check`). A no-fault run must pass cleanly. That run is the
   baseline, and it sets T and the RSS cap.
6. **Fault primitives, the seeded scheduler and `--only`,** in `nix/chaos/faults.py`.
7. **Named scenarios.**
8. **Reproduce and shrink.**
9. **`chaos.yml`** for nightly runs: artifact upload, step summary, trend comparison.
10. **Soak loop script** for reagent-test.
11. **Docs:** DESIGN.md gets a testing section, and the deck gets a slide on the lab and the
    nightly job.

## Left out, and why

- **Metering:** neither side exposes per-transfer receipts to compare, so "credit adds up" has
  no oracle yet. Relay quota and credit faults still run; their errors must surface as errors.
- **Publisher upload vs. subscriber count:** needs per-stream byte counts on the publisher.
- **Hidden tabs, DNS faults:** CDP has no page-visibility switch, and the lab has no DNS.
- **fd baselines:** connection churn makes fd counts noisy; the channel-leak check covers what
  matters.

## Open questions

- Does 12 GB / 4 vCPU hold 21 rtc-nodes, each with Arti, and 4 Chromium instances? This gets
  measured in steps 2–3. If not, the T-nodes run Arti only where it's tested, or the job moves
  to a larger self-hosted runner.
- What T should be. Resumption has a 60 s limit, so 30 s is a guess until the baseline run gives
  real numbers.
