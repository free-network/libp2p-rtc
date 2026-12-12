# rtc-node in Docker

Images, for linux/amd64, linux/arm64 and windows/amd64, built from the release binaries
(`docker/Dockerfile`) on every push to trunk:

- `ghcr.io/free-network/libp2p-rtc:nightly` updates its binary from the nightly release hourly,
  like the plain binaries. A recreated container starts from the image's binary and catches up
  within the hour.
- `ghcr.io/free-network/libp2p-rtc:immutable` (latest) and `:<commit>` (pinned) never change
  what runs: `docker compose pull && docker compose up -d` updates them.

- [`node/`](node/docker-compose.yml): a node for apps on the same host.
- [`relay/`](relay/docker-compose.yml): a public relay, with the limits of the project's own.

State (identity, ledger, Tor keys) is in the `/data` volume; keep it to keep the node's peer id
and onion address. Settings are the flags in `command:` or `/data/config.json` (PROTOCOL.md,
*Configuration*).

The WebSocket API has no authentication unless you set `--token`, so it's published on the
host's loopback only. `/admin` needs `--admin-token` when called from outside the container.
