libp2p-quic 0.14.0 from crates.io, patched for libp2p-rtc:

- A `Stream` dropped before it was closed resets its send side (`src/connection/stream.rs`), as
  yamux does. quinn finishes a dropped `SendStream`, so the peer read a clean end of a stream we
  abandoned: a raw stream cut short (its app's session ended, or it was reset) looked complete.
  Found by the chaos lab (plans/chaos-net.md). As in yamux, a stream whose peer already finished
  sending (we read its end) is finished instead: a QUIC reset discards what the peer hasn't read,
  and Kademlia's server drops its stream right after answering a requester that half-closed, so
  resetting there lost every DHT answer over QUIC.
- A `Connection` libp2p drops is closed, and its streams let go of their quinn halves
  (`src/connection.rs`, `src/connection/stream.rs`): they fail from then on. quinn keeps a
  connection's state, which holds the endpoint's UDP socket, while any stream handle lives:
  streams an app still held kept the socket of a node that had shut down, so a node started
  again in the same process couldn't listen on its port. Found by the chaos lab.

Used through `[patch.crates-io]` in the top-level Cargo.toml. Drop it once upstream resets too.
