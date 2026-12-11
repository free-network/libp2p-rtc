libp2p-stream 0.5.0-alpha from crates.io, patched for libp2p-rtc (Tor policy per channel):

- `Control::open_stream_on(connection, protocol)` opens a stream on one chosen connection,
  instead of a random connection to the peer.
- `IncomingStreams` yields `(PeerId, ConnectionId, Stream)`: which connection a stream came on.

Used through `[patch.crates-io]` in the top-level Cargo.toml. Drop it once upstream has both.
- `#![allow(unreachable_code)]` in lib.rs: newer rustc warns about upstream's `unreachable(never)` calls.
