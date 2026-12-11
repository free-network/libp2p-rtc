# rtc-node in Docker

Images: `ghcr.io/free-network/libp2p-rtc:nightly` (every push to trunk) and
`ghcr.io/free-network/libp2p-rtc:<commit>`, for linux/amd64, linux/arm64 and windows/amd64.
They're built from the release binaries (`docker/Dockerfile`).

- [`node/`](node/docker-compose.yml): a node for apps on the same host.
- [`relay/`](relay/docker-compose.yml): a public relay, with the limits of the project's own.

State (identity, ledger, Tor keys) is in the `/data` volume; keep it to keep the node's peer id
and onion address. Settings are the flags in `command:` or `/data/config.json` (PROTOCOL.md,
*Configuration*). Images don't update themselves: `docker compose pull && docker compose up -d`.

The WebSocket API has no authentication unless you set `--token`, so it's published on the
host's loopback only. `/admin` needs `--admin-token` when called from outside the container.
