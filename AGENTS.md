# libp2p-rtc — agent instructions

Rules for any AI agent (Claude Code, Codex, Copilot, …) working in this repository.

## Docs stay current with the code

- **Design and protocol.** [`DESIGN.md`](DESIGN.md) describes how the system is built;
  [`PROTOCOL.md`](PROTOCOL.md) specifies rtc-node's client protocol, the wire formats, node
  behaviour, configuration and the state dir. A change that alters any of those updates them in
  the *same* change.
- **The contributor deck.** [`docs/slides/design.md`](docs/slides/design.md) (Marp, diagrams as
  ```` ```mermaid ```` blocks) walks contributors through the protocol and the moving parts. When a
  change alters anything the deck shows (a protocol or wire format, a limit or default, a
  subsystem, a flow, a file in the state dir, a module, a test suite, a CI job), update the deck in
  the *same* change, checked against the code. It must build with
  `nix develop .#slides -c docs/slides/build.sh --png` (output in `docs/slides/out/`,
  gitignored): look at the rendered PNGs for slides that overflow.
- Where DESIGN.md and the code disagree, the code wins: fix the doc, and the deck.

## Code

- Don't run `cargo fmt` on the repository; keep the existing formatting of the lines you touch.
- `cargo clippy --all-targets` stays clean, natively and for `wasm32-unknown-unknown` (`web/`).
