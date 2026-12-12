#!/usr/bin/env bash
# Build the contributor deck (docs/slides/design.md).
#
#   docs/slides/build.sh            # HTML + PDF into docs/slides/out/
#   docs/slides/build.sh --png      # also one PNG per slide (to check layout)
#
# The deck's diagrams are ```mermaid blocks in the markdown. Marp doesn't
# render Mermaid, so mermaid-cli (`mmdc`) first rewrites the deck into
# out/design.md with every block replaced by an SVG it renders next to
# it (out/design-<n>.svg); Marp then builds that. Everything runs
# offline in headless Chromium. Tools come from `nix develop .#slides` (marp-cli,
# mermaid-cli, chromium); `nix build .#slides` runs this script in
# the sandbox. Env: OUT_DIR (default docs/slides/out), CHROME_PATH (the
# browser Marp uses), CHROME_NO_SANDBOX=1 (no Chromium sandbox: nix builds,
# containers).
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
out="${OUT_DIR:-$here/out}"
png=0
for a in "$@"; do
  case "$a" in
    --png) png=1 ;;
    *) echo "usage: $0 [--png]" >&2; exit 2 ;;
  esac
done

for t in marp mmdc; do
  command -v "$t" >/dev/null || { echo "$t not found: run in \`nix develop .#slides\`" >&2; exit 1; }
done

mkdir -p "$out"
rm -f "$out"/design*.svg "$out"/design*.png

puppeteer="$out/.puppeteer.json"
if [ "${CHROME_NO_SANDBOX:-}" = 1 ]; then
  echo '{"args":["--no-sandbox","--disable-gpu"]}' >"$puppeteer"
else
  echo '{}' >"$puppeteer"
fi

# 1. Mermaid blocks -> SVG files, referenced from the rewritten deck.
mmdc --quiet -i "$here/design.md" -o "$out/design.md" \
  -c "$here/mermaid.json" -p "$puppeteer" -b transparent -e svg
# Repo links are relative to docs/slides/; the built deck sits one level deeper.
sed -i 's#\(\](\|href="\)\.\./\.\./#\1../../../#g' "$out/design.md"

# 2. Marp: HTML (with speaker notes) and PDF (notes as PDF annotations).
# --html: the deck uses a few trusted HTML tags (two-column layout).
# </dev/null: marp reads the deck from stdin when stdin is not a terminal.
marp_opts=(--html --allow-local-files)
marp "${marp_opts[@]}" "$out/design.md" -o "$out/design.html" </dev/null
marp "${marp_opts[@]}" --pdf --pdf-notes "$out/design.md" -o "$out/design.pdf" </dev/null
if [ "$png" = 1 ]; then
  marp "${marp_opts[@]}" --images png "$out/design.md" -o "$out/design.png" </dev/null
fi

echo "built: $out/design.html $out/design.pdf"
