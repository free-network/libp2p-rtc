libp2p-relay 0.22.0 from crates.io, patched for libp2p-rtc (relays charge what they carry):

- `Config::circuit_bytes`: a hook called with `(sender, receiver, bytes)` for every chunk a
  circuit forwards, both ways. It returning `false` cuts the circuit ("Out of credit."). Upstream
  counts circuit bytes only to enforce `max_circuit_bytes`, and reports none.
- The connection handler learns its peer (`handler::Config::peer`): the source of the circuits it runs.

Used through `[patch.crates-io]` in the top-level Cargo.toml. Drop it once upstream reports
circuit bytes.
