# libp2p-rtc

A WebRTC-like peer link on [rust-libp2p](https://github.com/libp2p/rust-libp2p): direct or
relayed connections, NAT hole punching (DCUtR), relays metered by signed byte receipts with
proof-of-work repayment, reliable message channels, and an optional Tor fallback
(Arti onion services) with an onion-only privacy mode.

Built as a drop-in for WebRTC in [spore](https://github.com/scobru/spore); see
[DESIGN.md](DESIGN.md) for the design, status and roadmap.

```sh
cargo test                        # loopback tests
cargo test --features tor         # plus Tor (live test: -- --ignored, needs the Tor network)
nix flake check                   # NixOS VM test: real cone/symmetric NATs, relay quota,
                                  # and a private Tor network (chutney)
```

`rtc-demo` (`src/bin/rtc-demo.rs`) runs a tiny signalling server, a relay, and echo peers.

## License

MIT, see [LICENSE](LICENSE).
