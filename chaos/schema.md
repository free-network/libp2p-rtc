# Chaos lab records

Every agent, native (`rtc-chaos agent`) or browser (`nix/chaos/browser/agent.js`), writes one
JSON object per line to `<dir>/agents/<name>.jsonl`. `rtc-chaos check` reads them all, with the
lab's `timeline.json` and `nodes.json`. Every record has `t` (ms since the Unix epoch) and `ev`.

## Payloads

Every message an agent sends carries a header, so the receiver can check it on its own:

| bytes | field |
|---|---|
| 4 | magic `CHAO` |
| 8 | `uid`: the sending direction of one channel, random, hex in records |
| 8 | `seq`, u64 BE, from 0 |
| 8 | `ts`: send time, ms since the epoch, u64 BE |
| 8 | the first 8 bytes of SHA-256 of the payload |
| … | payload |

Raw streams carry one header-less blob: `uid` (8), `len` (u64 BE), `len` bytes, then the
SHA-256 of those bytes (32).

## Records

| `ev` | fields | when |
|---|---|---|
| `start` | `peer`, `browser` | the agent's node is up (again, after a session break) |
| `session` | `up`, `reason?` | the WebSocket to rtc-node came up or went down (native only) |
| `open` | `kind` (`rel`, `live`, `raw`, `echo`, `pub`, `sub`), `uid?`, `peer`, `to` (peer name), `out` | a channel or stream started; `out`: we opened it |
| `opened` | `kind`, `to`, `ms` | an `open` succeeded, after `ms` |
| `open_failed` | `kind`, `to`, `error` | `open`/`subscribe`/`publish` failed |
| `send` | `uid`, `seq`, `len` | a message was handed to the node |
| `unsent` | `uid`, `seq`, `error` | browsers: the SDK refused the message just recorded as `send` (not counted as sent) |
| `recv` | `uid`, `seq`, `len`, `ok`, `lat` | a message arrived; `ok`: the hash matched; `lat`: ms since `ts` |
| `gap` | `uid?`, `kind`, `lost` | the node reported lost frames (live channels, subscriptions) |
| `header` | `stream` | a subscription's next frame is the publisher's header |
| `frame` | `stream`, `seq`, `ok`, `lat`, `header` | a subscription delivered a frame; `stream`: the publisher's name |
| `stalled`, `resumed` | `uids` | a channel waits to resume, or did |
| `end` | `kind`, `uids` (`send`, `recv`), `error` (`null` or `{code, message}`), `sent`, `received` | a channel or stream ended, as the node or the session said |
| `raw_done` | `uid`, `ok`, `len` | a raw stream's receiver got the whole blob, `ok` if its hash matched |
| `flow` | `flow` | `/admin/flow` or `node.flow()` |
| `mesh` | `to`, `ok`, `ms`, `error?` | the final check: 1 MiB echoed through a fresh channel |
| `phase` | `name` (`run`, `drain`, `mesh`, `done`) | the agent moved on |
| `error` | `what` | the agent itself hit something unexpected |
