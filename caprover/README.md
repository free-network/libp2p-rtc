# libp2p-rtc relay on CapRover

Uses the nightly image CI publishes (`ghcr.io/scobru/libp2p-rtc:nightly`, see
`../.github/workflows/build.yml`). If Actions never ran on this fork, push the
default branch once, or switch to `ghcr.io/free-network/libp2p-rtc:nightly`.

## Deploy

1. CapRover dashboard: **Apps -> Create New App** -> name `libp2p-rtc-relay`.
2. **Config**: image `ghcr.io/scobru/libp2p-rtc:nightly`, command from
   `docker-compose.yml` but with the API on loopback
   (`--is-relay --port 4001 --ws-listen 127.0.0.1:7700 --external-ip YOUR.PUBLIC.IP`).
3. **Ports** (CapRover box network settings): `4001/udp`, `4001/tcp`,
   `4443/tcp` (WSS for browsers). Don't publish `7700` (see Gotchas).
4. **Persistent directories**: map container `/data` to a CapRover volume
   (identity key, ledger, relay list live there).
5. Deploy.

Or with Docker Compose directly: `docker compose -f caprover/docker-compose.yml up -d`

Check the node is reachable: its multiaddrs (including the relay address) are
written to `/data/addrs`.

## Deploy from git (captain-definition)

The repo root `captain-definition` wraps the nightly image and sets the relay
CMD, so CapRover can deploy straight from this branch (App -> Deployment ->
Method 3, repo `scobru/libp2p-rtc`, branch `caprover-relay`) or with
`caprover deploy`. The relay serves nothing over CapRover's HTTP proxy, so the
app's web address answers 502; that is expected. Still do the
Ports and Persistent directories steps above (UDP 4001 cannot go through the
CapRover proxy; publish it on the host).

## Gotchas

- **Keep port 7700 private.** The WebSocket API has no authentication unless
  `--token` is set, and relaying doesn't need it. `captain-definition` binds it
  to the container's loopback; the compose file publishes it on the host's
  loopback only. If you need it from outside, set `--token` with a secret first,
  and don't commit that secret.
- **Persist `/data`.** Without a volume the identity key is recreated on every
  deploy, so the relay gets a new peer ID each time. Log line to look for:
  `created a new identity` (should appear only on the first start).
- **`--external-ip`** (set in `captain-definition` / the compose file) must be
  the server's public IP. Without it the node logs
  `not announcing: no external address yet`. With it you should see
  `public address addr=/ip4/<IP>/udp/4001/...`.
- Deploying from git rebuilds from `captain-definition`; the compose file is
  only used by `docker compose`.
