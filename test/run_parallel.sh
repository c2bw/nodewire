#!/usr/bin/env bash
# Runs the suite in four parts at once, beside the shared tests on QUIC. Fails if any part fails.
set -u
cd "$(dirname "$0")/.."
unset NODEWIRE_TRANSPORT
logs=$(mktemp -d)
trap 'rm -rf "$logs"' EXIT
MIX_ENV=test mix compile --warnings-as-errors || exit 1
parts=(1 2 3 4 quic)
pids=()
for part in "${parts[@]}"; do
  if [ "$part" = quic ]; then
    NODEWIRE_TRANSPORT=quic mix test "$@" >"$logs/$part" 2>&1 &
  else
    MIX_TEST_PARTITION=$part mix test --partitions 4 "$@" >"$logs/$part" 2>&1 &
  fi
  pids+=($!)
done
status=0
for i in "${!parts[@]}"; do
  if ! wait "${pids[$i]}"; then
    status=1
    cat "$logs/${parts[$i]}"
  else
    tail -n 2 "$logs/${parts[$i]}"
  fi
done
exit $status
