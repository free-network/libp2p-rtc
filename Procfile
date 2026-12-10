# Local development: `overmind start` (tools in `nix develop`). Rebuilds and restarts the node when
# the code changes; its state (identity, config.json, ledger) stays in .dev/node.
# Apps connect to ws://127.0.0.1:7700/v1; admin at http://127.0.0.1:7700/admin. Pages served from
# http://127.0.0.1:8080 or http://localhost:8080 (e.g. examples/call) may connect too.
node: cargo watch --why -w src -w Cargo.toml -x 'run --bin rtc-node -- --state-dir .dev/node --ws-listen 127.0.0.1:7700 --allow-origin http://127.0.0.1:8080 --allow-origin http://localhost:8080 --auto-update false'
