yamux 0.14.1 from crates.io, patched for libp2p-rtc:

- A stream the remote reset (RST) before it finished sending reads as an error
  (`ConnectionReset`) once its buffered data is read, not as a clean end (`Ok(0)`). Upstream made
  the two look the same, so a raw stream whose sender was cut off (its app's session ended, or it
  was reset) looked complete to the reader. The same when the connection goes away under a
  stream that could still be read (`Active::drop_all_streams`). `Shared::reset`, set in
  `Connection::on_data`, `on_window_update` and `drop_all_streams`; read in `Stream::poll_read`.
  Found by the chaos lab (plans/chaos-net.md).

Used through `[patch.crates-io]` in the top-level Cargo.toml. Drop it once upstream tells the two
apart.
