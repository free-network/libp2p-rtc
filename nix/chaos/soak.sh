#!/usr/bin/env bash
# Soaks the chaos lab: random seeds, one after another, until stopped (plans/chaos-net.md).
# Each run's report goes to soak/<time>-<seed>/; failing seeds are listed in soak/failing.txt,
# to replay with `CHAOS_SEED=<seed> nix run .#chaos` and keep as scenarios once understood.
#
#   nix/chaos/soak.sh [MINUTES]     (on a machine with KVM, e.g. reagent-test)
set -u
minutes="${1:-30}"
cd "$(dirname "$0")/../.."
mkdir -p soak
while :; do
  seed=$(od -An -N4 -tu4 /dev/urandom | tr -d ' ')
  dir="soak/$(date +%Y%m%d-%H%M%S)-$seed"
  if nix run .#chaos -- --seed "$seed" --minutes "$minutes"; then
    verdict=pass
  else
    verdict=fail
    echo "$seed $dir" >> soak/failing.txt
  fi
  mv chaos-out "$dir" 2>/dev/null || mkdir -p "$dir"
  echo "$(date -Is) seed $seed: $verdict ($dir)"
done
