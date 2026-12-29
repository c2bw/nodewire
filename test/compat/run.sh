#!/usr/bin/env bash
# Checks this checkout against the published 0.1.3 over TLS, with each as the server.
set -u
cd "$(dirname "$0")/../.."
if [ -z "${NW_COMPAT_TIMED:-}" ]; then
  # Compiling this checkout doesn't count towards the limit.
  mix compile || exit 1
  NW_COMPAT_TIMED=1 exec timeout -k 5 60 test/compat/run.sh
fi

root=$PWD
tmp=$(mktemp -d)
trap 'kill $(jobs -p) 2>/dev/null; rm -rf "$tmp"' EXIT

# Each runs in a subshell and replaces it, so that the trap can kill it.
new() { exec mix run --no-compile test/compat/peer.exs "$@"; }

# Runs away from the checkout, with its own install directory.
old() {
  cd "$tmp" &&
    exec env -u MIX_ENV -u MIX_EXS -u MIX_DEPS_PATH -u MIX_BUILD_PATH -u MIX_BUILD_ROOT \
      MIX_INSTALL_DIR="$tmp/install" elixir "$root/test/compat/old_peer.exs" "$@"
}

pair() {
  echo "$1 server, $2 client"
  rm -f "$tmp/port"
  ("$1" server "$tmp/port") &
  server=$!
  until [ -s "$tmp/port" ]; do
    kill -0 "$server" 2>/dev/null || exit 1
    sleep 0.1
  done
  ("$2" client "$tmp/port") || exit 1
  wait "$server" || exit 1
}

pair new old
pair old new
