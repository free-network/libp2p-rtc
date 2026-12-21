libp2p-quic 0.14.0 from crates.io, patched for libp2p-rtc:

- A `Stream` dropped before it was closed resets its send side (`src/connection/stream.rs`), as
  yamux does. quinn finishes a dropped `SendStream`, so the peer read a clean end of a stream we
  abandoned: a raw stream cut short (its app's session ended, or it was reset) looked complete.
  Found by the chaos lab (plans/chaos-net.md).

Used through `[patch.crates-io]` in the top-level Cargo.toml. Drop it once upstream resets too.
