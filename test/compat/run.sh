#!/usr/bin/env bash
# Checks this checkout against the published 0.1.3 over TLS, with each as the server.
set -u
cd "$(dirname "$0")/../.."
root=$PWD

# Runs away from the checkout, with its own install directory.
old() {
  cd "$tmp" &&
    exec env -u NW_COMPAT_NEW -u MIX_ENV -u MIX_EXS \
      -u MIX_DEPS_PATH -u MIX_BUILD_PATH -u MIX_BUILD_ROOT \
      MIX_INSTALL_DIR="$tmp/install" elixir "$root/test/compat/old_peer.exs" "$@"
}

# Compiling this checkout and installing 0.1.3 don't count towards the 60 s.
if [ -z "${NW_COMPAT_TMP:-}" ]; then
  mix compile || exit 1
  NW_COMPAT_TMP=$(mktemp -d) || exit 1
  export NW_COMPAT_TMP
  trap 'rm -rf "$NW_COMPAT_TMP"' EXIT
  timeout -k 5 300 test/compat/run.sh install || exit
  timeout -k 5 60 test/compat/run.sh
  exit
fi

tmp=$NW_COMPAT_TMP
if [ "${1:-}" = install ]; then
  old install
  exit
fi

trap 'kill $(jobs -p) 2>/dev/null' EXIT

# Like old, runs in a subshell and replaces it, so that the trap can kill it.
new() { NW_COMPAT_NEW=1 exec mix run --no-compile test/compat/peer.exs "$@"; }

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
