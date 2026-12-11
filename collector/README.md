# rtc-collector

Takes libp2p-rtc nodes' lag reports on an onion service and shows them as dashboards. Nodes
probe two random peers every 15 minutes and send the results hourly, anonymously, over Tor. The
design and the privacy reasoning are in [plans/lag-watching.md](../plans/lag-watching.md); the
wire format is in [PROTOCOL.md](../PROTOCOL.md), *Lag reports*.

```sh
rtc-collector --state-dir /var/lib/rtc-collector [--http-listen 127.0.0.1:7702] [--onion-port 7701] [--difficulty 22]
```

What it does:
- **Address.** It prints its onion address and writes it to `<state-dir>/onion-address`. The key
  is under `<state-dir>/tor/`, so the address stays the same across restarts. Nodes send to it
  with `--collector <address>`; the public collector's address is built in.
- **Intake.** Each report is checked for schema, age (at most 48 hours), proof-of-work and
  duplicates.
- **Storage.** In `collector.db`, SQLite. Raw probes are kept 30 days. Hourly figures by path,
  relay, build and NAT are recomputed every 10 minutes and kept for good. Schema changes go
  through the migrations in `src/store.rs`.
- **Dashboards** (`?days=1|7|30|90`):
  - `/`: RTT, connect time and hole punching by path;
  - `/relays`: each relay's figures;
  - `/versions`: by build and by NAT.
- **API:** `GET /api/hourly?dim=all|path|relay|version|nat&days=N` returns the figures as JSON.

For tests and private setups, `--tcp-listen ADDR --offline` takes reports over plain TCP and runs
no Tor. Senders' IP addresses show then.

The public collector's dashboards: <https://libp2p-rtc-lag.mkg20001.net/>.

NixOS: `nixosModules.collector` (`services.rtc-collector`), with `package` set to this flake's
default package, which has both `rtc-node` and `rtc-collector`.
