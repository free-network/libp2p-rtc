#!/usr/bin/env bash
# Builds the GitHub Pages site into $2 (default _site):
#   index.html     this directory's index.md
#   protocol.html  PROTOCOL.md (rtc-node's WebSocket API)
#   sdk/           TypeDoc of @libp2p-rtc/web
#   web/           the SDK itself (dist/, pkg/), importable from the site, and its npm tarball
#   examples/call/ the call example; ?node=browser loads ../../web/dist/index.js
#   slides/        the contributor deck (docs/slides), if $3 is given
# $1 is the built SDK package (default: result, from `nix build .#web`); $3 the built deck
# (`nix build .#slides`).
# Needs pandoc and npm.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$here")
pkg=$(realpath "${1:-$root/result}")
out=$(realpath -m "${2:-$root/_site}")

rm -rf "$out" && mkdir -p "$out/web" "$out/examples/call"
cp "$here/style.css" "$here/logo.svg" "$out/"
render() { pandoc --standalone --css style.css --include-in-header "$here/head.html" --include-before-body "$here/nav.html" "$@"; }
render "$here/index.md" -o "$out/index.html"
render --toc --toc-depth 3 --shift-heading-level-by=-1 "$root/PROTOCOL.md" -o "$out/protocol.html"

cp -r "$pkg/dist" "$pkg/pkg" "$pkg/package.json" "$pkg/README.md" "$out/web/"
chmod -R u+w "$out/web"
(cd "$out" && npm pack --silent ./web >/dev/null && mv libp2p-rtc-web-*.tgz libp2p-rtc-web.tgz)

(cd "$root/examples/call" && cp index.html *.js README.md "$out/examples/call/")
rm -f "$out/examples/call/"playwright*.js

if [ -n "${3:-}" ]; then
  mkdir -p "$out/slides"
  cp "$3"/design.html "$out/slides/index.html"
  cp "$3"/design.pdf "$3"/design-*.svg "$out/slides/"
  chmod -R u+w "$out/slides"
fi

# TypeDoc reads the TypeScript, which imports the wasm-bindgen typings from ../pkg.
work=$(mktemp -d) && trap 'rm -rf "$work"' EXIT
cp -r "$root/web/ts" "$root/web/tsconfig.json" "$root/web/README.md" "$work/"
cp -r "$pkg/pkg" "$work/pkg" && chmod -R u+w "$work"
(cd "$here" && npm ci --silent)
"$here/node_modules/.bin/typedoc" --tsconfig "$work/tsconfig.json" --entryPoints "$work/ts/index.ts" \
  --readme "$work/README.md" --name "@libp2p-rtc/web" --favicon "$here/logo.svg" --out "$out/sdk"
