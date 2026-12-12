# libp2p-rtc

A WebRTC-like peer link on [rust-libp2p](https://github.com/libp2p/rust-libp2p): direct or
relayed connections, NAT hole punching (DCUtR), relays metered by signed byte receipts with
proof-of-work repayment, reliable message channels, live streams to many listeners that relays
copy from one upload (replicator streams), and Tor (always on)
(Arti onion services) with an onion-only privacy mode.

Browsers run the same node as [`@libp2p-rtc/web`](web/) (wasm, over secure websockets),
with the TypeScript API apps use with rtc-node. Publicly reachable nodes get certificates from
[nodetrust](https://github.com/mkg20001/rust-libp2p-nodetrust) so browsers can dial them.

Site: <https://free-network.github.io/libp2p-rtc/>, with the protocol, the SDK's API reference
and the call example running in the browser (built by CI from `site/`).

Built as a drop-in for WebRTC in [spore](https://github.com/scobru/spore); see
[DESIGN.md](DESIGN.md) for the design, status and roadmap.

```sh
cargo test                        # loopback tests (Tor offline)
cargo test --test tor -- --ignored  # live Tor test, needs the Tor network
nix flake check                   # NixOS VM test: real cone/symmetric NATs, relay quota,
                                  # and a private Tor network (chutney)
```

`rtc-node` is the library as a standalone node that apps drive over a WebSocket
([PROTOCOL.md](PROTOCOL.md)). Apps open channels to peers by id; the node finds them (gossipsub +
DHT), picks relays and keeps channels running. Once it's publicly reachable over IPv4 or IPv6 (AutoNAT,
UPnP or `--external-ip`) it relays for others too; `--is-relay` makes it a relay regardless (NixOS module:
`nixosModules.relay`). Its admin web UI (status, connection graph, settings) is on the same port:
`http://127.0.0.1:7700/`. For development, `overmind start` runs it under `cargo watch`.

Nodes measure how they reach random peers and send the results, anonymously and over Tor, to
the lag collector ([`collector/`](collector/), PROTOCOL.md *Lag reports*); `--report false` keeps
them local. The figures: <https://libp2p-rtc-lag.mkg20001.net/>.

Every push to `trunk` publishes static binaries for Linux, macOS and Windows as the
[`nightly`](https://github.com/free-network/libp2p-rtc/releases/tag/nightly) release. Those
binaries update themselves: hourly, they compare their own SHA-256 with the one in the release's
`SHA256SUMS`, and when it differs they download the new binary, swap it in and restart once no
channel is open (after a day at the latest)
(`--auto-update false` turns this off; `rtc-node update` updates once). Builds from source never
update themselves. The NixOS module seeds the nightly into its state dir and lets it update itself.
If the node stops on a fatal error or panic, it checks for a newer nightly first and restarts
into it if there is one. A freshly updated binary is on trial for 10 minutes: if it crashes, or is
killed and started again, in that time, the node puts the previous binary back and skips that
release until the next one. `rtc-node --version` and the admin page show the commit a release
binary was built from.

The same binaries are published as container images (linux/amd64, linux/arm64, windows/amd64):
`ghcr.io/free-network/libp2p-rtc:nightly` updates itself the same way, and `:immutable` (or
`:<commit>`) never does; see [`examples/docker`](examples/docker) for a node and a relay with
Docker Compose.

Release binaries also send crash reports to the project's Sentry: panics, rtc-node's own errors
and warnings, and the error it exits with. They don't send the host name, and nodes in
onion-only mode never report. `--crash-reports false` turns reports off. `SENTRY_DSN` sends
them to another Sentry project, and turns them on in builds from source.

[`examples/call`](examples/call) is a browser app for video and audio group calls over
`rtc-node`, with Playwright tests.

`rtc-demo` (`src/bin/rtc-demo.rs`) runs a tiny signalling server and echo peers for the NixOS VM test.

Contributors: [`docs/slides/design.md`](docs/slides/design.md) is a slide deck (Marp + Mermaid) on
the protocol and the moving parts. Build it with `nix develop .#slides -c docs/slides/build.sh`
(HTML and PDF in `docs/slides/out/`) or `nix build .#slides`.

## License

MIT, see [LICENSE](LICENSE).
