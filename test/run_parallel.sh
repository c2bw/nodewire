#!/usr/bin/env bash
# Runs the suite in four parts at once. Fails if any part fails.
set -u
cd "$(dirname "$0")/.."
logs=$(mktemp -d)
trap 'rm -rf "$logs"' EXIT
MIX_ENV=test mix compile --warnings-as-errors || exit 1
pids=()
for part in 1 2 3 4; do
  MIX_TEST_PARTITION=$part mix test --partitions 4 "$@" >"$logs/$part" 2>&1 &
  pids+=($!)
done
status=0
for part in 1 2 3 4; do
  if ! wait "${pids[$((part - 1))]}"; then
    status=1
    cat "$logs/$part"
  else
    tail -n 2 "$logs/$part"
  fi
done
exit $status
