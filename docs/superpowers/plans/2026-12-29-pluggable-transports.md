# Pluggable Transports and QUIC Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Let NodeWire users choose TLS or QUIC per endpoint, with per-message ordering, while handlers and sends stay the same.

**Architecture:** A `NodeWire.Transport` behaviour carries whole messages on named lanes. `Transport.TLS` puts every lane on one connection. `Transport.QUIC` maps lanes to streams using two pure modules, `Outbound` and `Inbound`. The session stops calling `:ssl`, and tracks sends that finish later.

**Tech Stack:** Elixir 1.18+, OTP 27+, `:ssl`, `:telemetry`, `quicx ~> 0.1.3` (optional), ExUnit.

**Spec:** `docs/superpowers/specs/2026-12-29-pluggable-transports-design.md`. Read it first: this plan doesn't repeat its reasoning.

## Global Constraints

- Elixir `>= 1.18.0` and OTP 27+. No new dependency except `{:quicx, "~> 0.1.3", optional: true}`.
- The bytes sent over TLS don't change: 0.2.0 and 0.1.3 must interoperate both ways.
- Messages are never resent. `:ok` means handed to the local transport.
- `lib/node_wire/session.ex` must contain neither `:ssl` nor `Quicx` after Task 2.
- Keys, payloads and credentials never appear in telemetry, logs, errors or `inspect`.
- One server uses one transport. Mixed transports are deferred to 0.3; don't add them.
- `NodeWire.Transport` stays `@moduledoc false`.
- Defaults: `max_lanes` 16, `max_lane_pending_messages` 256, `max_lane_pending_bytes` `max(16_777_216, max_packet_bytes)`, `max_receive_bytes` four times that, `stream_window` 1 MiB (1_048_576), write piece 256 KiB (262_144), idle lane 1,000 ms, close wait 1,000 ms, `:none` lanes 4, ALPN `"nodewire/1"`.
- Work on branch `pluggable-transports`. Every commit passes `mix format --check-formatted`, `mix compile --warnings-as-errors` and `test/run_parallel.sh`.
- Never publish to Hex or push without the author asking.

## Review Focus

1. **UDP is blocked or nothing answers:** a QUIC client reports `:connect_failed` within the TLS deadline and keeps retrying. (Task 10)
2. **The server restarts on the same port:** a QUIC client reconnects without intervention, with fresh handler state. (Task 10)
3. **Both sides send messages larger than the stream window at once:** both arrive; neither side waits forever. (Task 11)
4. **`key: nil`**, as from a missing map field: treated as no key, for grouped and ungrouped messages alike. (Task 3)
5. **IPv6 server and an IP address as host:** QUIC connects when the certificate covers it or verification is off. (Task 9)

## File Structure

| File | Responsibility |
| --- | --- |
| `lib/node_wire/transport.ex` | Behaviour, shared types, `resolve!/1` |
| `lib/node_wire/transport/tls.ex` | All `:ssl` calls and TLS options |
| `lib/node_wire/transport/quic.ex` | All `Quicx` calls; turns commands into I/O |
| `lib/node_wire/transport/quic/record.ex` | Record encoding and decoding |
| `lib/node_wire/transport/quic/outbound.ex` | Pure: lanes, order and ordering points when sending |
| `lib/node_wire/transport/quic/inbound.ex` | Pure: reassembly, holding, fairness and budget when receiving |
| `lib/node_wire/transport/quic/options.ex` | Pure: validates QUIC options and windows |
| `lib/node_wire/{session,config,admission,connection,protocol,conn,events}.ex`, `server/listener.ex` | Modified |
| `test/support/test_transport.ex` | In-memory transport whose lanes can stall |
| `test/support/udp_proxy.ex` | Limits, delays, drops or blocks UDP |
| `test/run_parallel.sh` | Runs the suite in four parallel parts |

---

### Task 1: Transport behaviour and TLS adapter

**Files:**
- Create: `lib/node_wire/transport.ex`, `lib/node_wire/transport/tls.ex`, `test/transport_tls_test.exs`, `test/run_parallel.sh`

**Interfaces:**
- Consumes: `NodeWire.Config` as it is today.
- Produces, in `NodeWire.Transport`:

```elixir
@type lane :: :default | :none | {group :: atom(), :unkeyed | {:key, term()}}
@type conn :: term()
@type event ::
        {:frame, binary()} | {:sent, reference()} | {:send_failed, reference()} | {:closed, atom()}

@callback multi_lane?() :: boolean()
@callback validate!(opts :: keyword(), NodeWire.Config.t()) :: term()   # kept as config.transport_opts
@callback listen(NodeWire.Config.t()) :: {:ok, listener :: term()} | {:error, atom()}
@callback port(listener :: term()) :: :inet.port_number()
@callback close_listener(listener :: term()) :: :ok
@callback accept(listener :: term()) ::
            {:ok, pending :: term()} | {:retry, atom()} | {:refused, atom()} | {:error, term()}
@callback handshake(pending :: term(), NodeWire.Config.t()) :: {:ok, conn()} | {:error, atom()}
@callback discard(pending :: term()) :: :ok
@callback connect(NodeWire.Config.t()) :: {:ok, conn()} | {:error, atom()}
@callback controlling_process(pending_or_conn :: term(), pid()) :: :ok | {:error, term()}
@callback peername(conn()) :: {:ok, {:inet.ip_address(), :inet.port_number()}} | {:error, term()}
@callback recv_control(conn(), timeout()) :: {:ok, binary(), conn()} | {:error, atom(), conn()}
@callback send_control(conn(), binary()) :: {:ok, conn()} | {:error, conn()}
@callback activate(conn()) :: conn()          # negotiation succeeded: use the full packet limit
@callback next(conn()) :: conn()              # ask for one more application frame
@callback send_message(conn(), lane(), reference(), binary()) ::
            {:ok, conn()} | {:pending, conn()} | {:error, conn()}
@callback handle_message(term(), conn()) :: {[event()], conn()} | :unknown
@callback own_message?(term()) :: boolean()   # any connection's messages, by shape
@callback await(conn()) :: {[event()], conn()} # blocks until one pending write settles
@callback ordering_point(conn(), :enter | :leave) :: conn()
@callback allow_lanes(conn()) :: conn()
# last_frame is CLOSE after activate/1 and REJECT before it; it must reach the peer if it can
@callback close(conn(), last_frame :: binary() | nil, timeout_ms :: non_neg_integer()) :: :ok
```

- Produces `NodeWire.Transport.resolve!(term()) :: {module(), keyword()}`: `{:tls, opts}` gives `{NodeWire.Transport.TLS, opts}`; `{module, opts}` is accepted for a loaded module exporting `multi_lane?/0` (used by tests, undocumented). Anything else raises `ArgumentError, "unknown transport"`.
- Produces `NodeWire.Transport.TLS.socket_options(config, :handshake | :session)` and `extra_socket_options(config)`, moved from `Config` with identical results.

- [ ] **Step 1: Create the branch and the test runner**

`test/run_parallel.sh` (executable). Extra arguments go to `mix test`:

```bash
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
```

Run: `git switch -c pluggable-transports && test/run_parallel.sh`
Expected: exit 0, 99 passed across the parts.

- [ ] **Step 2: Write failing adapter tests**

`test/transport_tls_test.exs` uses `TestTLS` options with `Config.build/2`, and both ends in the test process's tasks:

| Test | Assertions |
| --- | --- |
| "frames cross in both directions" | After `listen`, `accept`, `handshake`, `connect`: a frame given to `send_control/2` is returned by the peer's `recv_control/2` |
| "messages are delivered one at a time after next/1" | After `activate/1`, two `send_message/4` calls each return `{:ok, _}`. The peer gets no `{:ssl, _, _}` before `next/1`, then one message per `next/1`, which `handle_message/2` turns into `{[{:frame, frame}], conn}` |
| "lanes don't change the bytes" | Sending the same frame on `:default`, `:none` and `{:files, {:key, 1}}` delivers three equal binaries |
| "a closed peer is reported" | `handle_message/2` returns `{[{:closed, :transport_closed}], _}` |
| "messages are recognized by shape" | `own_message?/1` is true for `{:ssl, :x, :y}`, `{:ssl_closed, :x}`, `{:ssl_error, :x, :y}` and `{:ssl_passive, :x}`; false for `{:job, 1}` |
| "connect errors are classed" | A closed port gives `{:error, :connect_failed}`. Host `127.0.0.1` with the fixture certificate gives `{:error, :tls_verification_failed}` |

- [ ] **Step 3: Run them**

Run: `mix test test/transport_tls_test.exs`
Expected: FAIL, `NodeWire.Transport.TLS` is undefined.

- [ ] **Step 4: Implement both modules**

Move code; don't redesign it. From `session.ex`: connect options, `connect_error/1` and its alert list. From `listener.ex`: listen options and errors, `@transient_accept_errors` (now `{:retry, reason}`), `discard/1`. From `config.ex`: `socket_options/2` and `extra_socket_options/1`. Leave the originals in place until Task 2.

`multi_lane?/0` is false. `ordering_point/2` and `allow_lanes/1` return the connection unchanged. `await/1` raises, since TLS never has pending writes. `close/3` sends the frame if given, then calls `:ssl.close/1`. `handshake/2` returns `{:error, :tls_handshake_failed}` on any failure and closes the socket. `validate!/2` returns `%{tls: keyword, socket_flags: list}` and raises today's messages for a bad `:verify`.

- [ ] **Step 5: Run the tests and commit**

Run: `mix test test/transport_tls_test.exs && test/run_parallel.sh`
Expected: PASS.

```bash
git add lib test && git commit -m "Add a transport behaviour and move TLS calls into an adapter"
```

### Task 2: Run the session, listener and config on the behaviour

**Files:**
- Modify: `lib/node_wire/session.ex`, `lib/node_wire/server/listener.ex`, `lib/node_wire/config.ex`, `lib/node_wire/conn.ex`, `lib/node_wire/events.ex`
- Modify tests that call `Config.socket_options` or `Config.extra_socket_options`: `send_timeout_test`, `tcp_user_timeout_test`, `socket_defaults_test`, `loopback_tls_test`
- Test: `test/observability_test.exs`

**Interfaces:**
- Consumes: everything from Task 1.
- Produces: `Config` fields `:transport_module`, `:transport_opts` and `:transport` (the raw `[host:, port:, options:]` list). `Config.t()` type. `NodeWire.Conn` field `:transport`, `:tls | :quic | module()`. Session state field `:link` (the transport connection) replacing `:socket`. Session messages `{:bootstrap, link}`.

- [ ] **Step 1: Write failing tests**

In `observability_test.exs`: "telemetry and snapshots name the transport". `Server.connection/2` returns `%{transport: :tls}`, and a `:ready` event has `metadata.transport == :tls`. A `:connection_refused` event has it too.

In `options_test.exs`: "an unknown transport is rejected". `transport: {:carrier_pigeon, []}` raises `ArgumentError, "unknown transport"` on both endpoints.

- [ ] **Step 2: Run them**

Run: `mix test test/observability_test.exs test/options_test.exs`
Expected: both new tests FAIL.

- [ ] **Step 3: Switch over**

- Config: `resolve!/1`, then `check_keys!(transport, [:host, :port, :options], "transport options")`, then `validate!/2` last, once the other fields are set. Remove the TLS code moved in Task 1 and the fields `:tls` and `:socket_flags`.
- Session: every call goes through `s.c.transport_module`. Put this clause ahead of the app catch-all: a message for which `own_message?/1` is true but `handle_message/2` returns `:unknown` is dropped. `reserved_message?/1` becomes `own_message?/1` or a `:nodewire_app` / `:nw_timer` tuple.
- Session handles events in order: `:frame` goes to `incoming/2`, then `next/1`; `:closed` stops with its reason.
- Session calls `ordering_point(link, :enter)` when it becomes ready (including when the initial phase is the ready one), `:leave` when it leaves ready, and `allow_lanes/1` the first time it becomes ready.
- In `cleanup/2`, release the identity, then close the link, then run `handle_disconnect/3`. Graceful closes (`{:close, id, reason}` and the `:close` action) pass the CLOSE frame to `close/3` with 1,000 ms instead of sending it themselves; keep it in the session state as `:goodbye` until cleanup. REJECT frames, including the listener's `server_busy`, go the same way, because QUIC discards unsent data on close. Other stops pass `nil` and 0.
- Listener: `{:retry, reason}` keeps the once-per-run warning and 100 ms delay; `{:refused, reason}` emits `:connection_refused` and continues.

- [ ] **Step 4: Verify**

Run: `test/run_parallel.sh; grep -nE ':ssl|Quicx' lib/node_wire/session.ex lib/node_wire/server/listener.ex lib/node_wire/config.ex`
Expected: tests PASS and grep prints nothing. Only the four listed test files changed, apart from the new tests, and only where they named moved functions.

- [ ] **Step 5: Commit**

```bash
git add lib test && git commit -m "Run sessions and listeners through the transport behaviour"
```

### Task 3: Ordering declarations and keys

**Files:**
- Modify: `lib/node_wire/protocol.ex`, `lib/node_wire/session.ex`, `lib/node_wire/connection.ex`, `lib/node_wire/handler.ex` (types), `lib/node_wire.ex` (types)
- Test: `test/ordering_test.exs`, `test/contracts_test.exs`

**Interfaces:**
- Produces: `message(name, id: n, order: atom)`. Generated `message_order/0 :: %{atom() => :default | :none | atom()}`.
- Produces: `NodeWire.Protocol.lane(module, name, opts :: keyword()) :: {:ok, Transport.lane()} | {:error, :key_not_supported}`. An unknown name gives `{:ok, :default}`; the existing check rejects it later.
- Produces: send option `:key`, and handler actions `{:send, message, opts}` where `opts` is a keyword list with only `:tag` and `:key`.

- [ ] **Step 1: Write failing tests**

```elixir
defmodule NodeWire.OrderedProtocol do
  use NodeWire.Protocol, id: "nodewire.ordered", version: 1, codec: :erlang_term
  message(:job, id: 1)
  message(:chunk, id: 2, order: :files)
  message(:metric, id: 3, order: :none)
end

test "declarations and keys choose a lane" do
  lane = &NodeWire.Protocol.lane(NodeWire.OrderedProtocol, &1, &2)
  assert lane.(:job, []) == {:ok, :default}
  assert lane.(:chunk, []) == {:ok, {:files, :unkeyed}}
  assert lane.(:chunk, key: "a") == {:ok, {:files, {:key, "a"}}}
  assert lane.(:chunk, key: nil) == {:ok, {:files, :unkeyed}}
  assert lane.(:metric, []) == {:ok, :none}
  assert lane.(:job, key: nil) == {:ok, :default}
  assert lane.(:job, key: "a") == {:error, :key_not_supported}
  assert lane.(:metric, key: "a") == {:error, :key_not_supported}
end
```

Also:
- "order: :default and non-atoms fail to compile": `order: :default`, `order: nil` and `order: "files"` each raise `ArgumentError, "invalid NodeWire protocol declaration"`. Follow "compile time DSL checks" in `contracts_test.exs`.
- "a key on an ungrouped message is refused and keeps the connection": over TLS, `Client.send(client, {:job, 1}, key: "a")` returns `{:error, {:invalid_outbound, :key_not_supported}}`, then a plain send returns `:ok`.
- "handler actions accept a key and a tag together": a handler returns `{:send, {:chunk, 1}, key: "a", tag: :t}`; the peer gets the chunk and `handle_sent(:t, _, _)` runs.
- "message telemetry has the order but not the key": `:socket_write`, `:send_accepted` and `:message_received` have `metadata.order == :files`, and `inspect(metadata)` doesn't contain the key.

- [ ] **Step 2: Run them**

Run: `mix test test/ordering_test.exs test/contracts_test.exs`
Expected: new tests FAIL.

- [ ] **Step 3: Implement**

The session passes the lane to `send_message/4`, but always `:default` while its phase isn't ready. The key check happens in `outgoing/3` alongside the unknown-message check, so public and handler sends agree. `valid_actions?/2` accepts the two option names in either order and rejects any other.

- [ ] **Step 4: Verify and commit**

Run: `test/run_parallel.sh`
Expected: PASS.

```bash
git add lib test && git commit -m "Let messages declare their order and sends give a key"
```

### Task 4: Sends that finish later

**Files:**
- Modify: `lib/node_wire/session.ex`
- Create: `test/support/test_transport.ex`, `test/pending_send_test.exs`

**Interfaces:**
- Consumes: `send_message/4` returning `{:pending, conn}`, and events `{:sent, ref}` and `{:send_failed, ref}`.
- Produces: session state `pending :: %{reference() => %{from: GenServer.from() | nil, tag: {:ok, term()} | :error, token: reference() | nil, lane: lane(), bytes: pos_integer(), started: integer(), type: atom()}}`.
- Produces `NodeWire.TestTransport`: `multi_lane?/0` is true; connects through Erlang messages between processes on one node, with a listener registered by port number. Test controls: `stall(link_owner_pid, lane)`, `resume(link_owner_pid, lane)`, `fail(link_owner_pid, lane)`. A stalled lane returns `{:pending, _}` and neither delivers nor settles until resumed. Its options are `transport: {NodeWire.TestTransport, [host: "test", port: p, options: []]}`. `ordering_point/2` and `allow_lanes/1` record calls, readable with `calls(link_owner_pid)`.

- [ ] **Step 1: Write failing tests**

Use `OrderedProtocol`, single-phase endpoints and `TestTransport`. Send stalled messages from tasks.

| Test | Assertions |
| --- | --- |
| "a stalled lane doesn't block others" | With `{:files, :unkeyed}` stalled, a `:chunk` send stays unanswered for 100 ms while a `:job` send returns `:ok` and arrives. After resuming, the first returns `:ok` |
| "handle_sent runs when its own message is written" | A tagged stalled send, then a tagged `:job`: tags are recorded as `[:job, :chunk]`, and each caller is answered after its own tag |
| "a caller timeout keeps the send and its queue slot" | `timeout_ms: 50` on a stalled lane returns `{:error, {:outcome_unknown, :timeout}}`; after resuming, the message arrives exactly once and the slot is released |
| "losing the connection answers waiting callers" | Killing the peer's owner gives `{:error, {:outcome_unknown, :connection_lost}}` |
| "a failed write closes the connection" | After `fail/2`, the caller gets `{:error, {:outcome_unknown, :write_failed}}` and the client reason is `:transport_closed` |
| "a crash in handle_sent is ambiguous" | The caller gets `{:error, {:outcome_unknown, :post_send_failed}}` and the connection closes |
| "ordering points follow the ready phase" | With phases `setup -> ready -> draining`, `calls/1` is `[{:ordering_point, :enter}, :allow_lanes, {:ordering_point, :leave}]` |

- [ ] **Step 2: Run them**

Run: `mix test test/pending_send_test.exs`
Expected: FAIL.

- [ ] **Step 3: Implement**

`outgoing` returns `{:ok, s}` or `{:pending, s}`. When pending, `handle_call` returns `{:noreply, s}` and keeps the admission token. One function, `settle(s, ref, :sent | :failed)`, runs `handle_sent/3`, emits telemetry, replies and releases the token; immediate sends use it too. `:socket_write` is emitted there, measured from `started`.

- [ ] **Step 4: Verify and commit**

Run: `test/run_parallel.sh`
Expected: PASS.

```bash
git add lib test && git commit -m "Keep the connection responsive while a send is waiting"
```

### Task 5: Limits per lane

**Files:**
- Modify: `lib/node_wire/admission.ex`, `lib/node_wire/connection.ex`, `lib/node_wire/config.ex`, `lib/node_wire/session.ex`
- Test: `test/admission_test.exs`, `test/limits_config_test.exs`, `test/pending_send_test.exs`

**Interfaces:**
- Produces: `Admission.checkout(pid, lane :: Transport.lane() | :notify, bytes)`. Limits `:max_lane_pending_messages`, `:max_lane_pending_bytes`, `:max_lanes`, `:max_receive_bytes`, accepted on every transport.

- [ ] **Step 1: Write failing tests**

- Admission: "one lane can't use the whole allowance". With lane limits of 2 messages and a total of 4, a third checkout on `{:files, :unkeyed}` returns `{:error, :busy, _}`, `:default` still succeeds, and releasing one lets the lane continue. Repeat for bytes.
- Admission: "notifications count toward the total only".
- Config defaults, asserted exactly:

| | TLS | `multi_lane?` transport |
| --- | --- | --- |
| `max_lane_pending_messages` / `max_pending_messages` | 256 / 256 | 256 / 1024 |
| `max_lane_pending_bytes` / `max_pending_bytes` | 16_777_216 / 16_777_216 | 16_777_216 / 67_108_864 |
| With `max_packet_bytes: 20_000_000`: lane / total bytes | 20_000_000 / 20_000_000 | 20_000_000 / 80_000_000 |
| With `max_lane_pending_messages: 10`: total | 256 | 40 |

  Explicit totals are kept as given. `max_lanes: 0` raises `"invalid limits"`; so does `max_lanes: 1025`.
- Pending sends: "handler sends stop at the lane limit". With a lane limit of 2 messages and the lane stalled, a handler returning five `:send` actions blocks (a later `notify` isn't handled within 100 ms). After resuming, all five arrive in order and the notification is handled.

- [ ] **Step 2: Run them**

Run: `mix test test/admission_test.exs test/limits_config_test.exs test/pending_send_test.exs`
Expected: new tests FAIL.

- [ ] **Step 3: Implement**

The caller works out the lane with `Protocol.lane/3` from `conn.protocol`; if that is `nil` or the key is refused, it uses `:default` and the session reports the error. For handler sends, after each action the session calls `await/1` while that lane's entries in `pending` with `from: nil` exceed either limit, handling returned events. Frames returned by `await/1` are kept and processed after the current callback.

- [ ] **Step 4: Verify and commit**

Run: `test/run_parallel.sh`
Expected: PASS.

```bash
git add lib test && git commit -m "Limit queued sends per lane"
```

### Task 6: Check the quicx assumptions

**Files:**
- Modify: `mix.exs`, `mix.lock`
- Create: `test/quicx_assumptions_test.exs`

**Interfaces:**
- Produces: `quicx` available in dev and test, and evidence for the design. If a test fails, **stop and report to the author**: the spec says to fix `quicx` first, which is a separate repository.

- [ ] **Step 1: Add `{:quicx, "~> 0.1.3", optional: true}` and run `mix deps.get`**

- [ ] **Step 2: Write the tests over loopback with the fixture certificates**

| Test | Assertions |
| --- | --- |
| "an unread stream leaves the others flowing" | `stream_window: 65_536`, `connection_window: 1_048_576`. A 1 MB `send_async` on stream A stays unanswered for 300 ms while 100 round trips on stream B finish. Reading A then completes the write |
| "opening without credit returns at once" | Peer has `max_uni_streams: 1`. The second `open_stream(conn, :uni, 0)` returns `{:error, :timeout}` in under 50 ms. It succeeds within 2 s of the first being finished and read |
| "data arrives when the closer waits" | One side sends 1 MB with `fin: true`, then `wait_closed/2`. The other reads all of it to `:eof`, then closes |
| "connection and control stream can move between processes" | Accept in one process, transfer the connection before accepting any stream, then accept and use a stream in the new owner |

- [ ] **Step 3: Run and commit**

Run: `mix test test/quicx_assumptions_test.exs`
Expected: PASS. If the no-credit error differs from `:timeout`, record the real value here and use it in Task 9.

```bash
git add mix.exs mix.lock test && git commit -m "Add quicx as an optional dependency and test what NodeWire relies on"
```

### Task 7: Records and the sending side

**Files:**
- Create: `lib/node_wire/transport/quic/record.ex`, `lib/node_wire/transport/quic/outbound.ex`
- Test: `test/quic_record_test.exs`, `test/quic_outbound_test.exs`

**Interfaces:**
- Produces `Record`: a record is `<<type::8, length::32, body::binary>>`.

| Type | Name | Body | Stream |
| --- | --- | --- | --- |
| 1 | `:frame` | A NodeWire frame | Any |
| 2 | `:preface` | `<<"NWQ", 1, max_lanes::16>>` | Control, first |
| 3 | `:lane` | `<<number::64, barrier::64>>` | Lanes, first. The default lane is `0, 0` |
| 4 | `:sync` | `<<opened::64>>` | Default lane |
| 5 | `:done` | `<<number::64>>` | Control |

  `encode(type, value) :: iodata()`; `header(binary()) :: {:ok, type, length, rest} | :more | {:error, :invalid_frame}`; `body(type, binary()) :: {:ok, value} | {:error, :invalid_frame}`. Any type other than `:frame` with the wrong length is invalid.

- Produces `Outbound`. `target` is `:default` or a lane number starting at 1:

```elixir
@type command ::
        {:open, pos_integer()}
        | {:write, target, ref :: reference() | nil, iodata()}
        | {:finish, target}
        | {:idle_timer, pos_integer(), token :: reference()}
new(peer_max_lanes) :: t
send(t, Transport.lane(), reference(), frame) :: {[command], t}
ordering_point(t, :enter | :leave) :: {[command], t}
close(t, frame) :: {[command], t}
written(t, target) :: {[command], t}          # the target's current write finished
idle(t, pos_integer(), token) :: {[command], t}
done(t, pos_integer()) :: {:ok, [command], t} | {:error, :invalid_lane}
```

  At most one `:write` is outstanding per target; `written/2` releases the next. The adapter runs commands in list order, so `:open` comes before that lane's first `:write`. Splitting writes into pieces is the adapter's job.

- [ ] **Step 1: Write failing record tests**

Round trip for each type; `header/1` gives `:more` for 0 to 4 bytes; unknown type 9 and a `:sync` of length 7 are `{:error, :invalid_frame}`; golden bytes: `IO.iodata_to_binary(encode(:done, 5)) == <<5, 8::32, 5::64>>`.

- [ ] **Step 2: Write failing outbound tests**

| Test | Assertions |
| --- | --- |
| "default messages share one target" | Two sends give one `:write`; the second appears after `written/2` |
| "each key gets its own lane" | Keys a and b open lanes 1 and 2, each starting with a `:lane` record |
| "lanes carry the barrier" | Three default sends, `:enter`, then a chunk: the lane record is `{1, 3}` |
| "independent messages use the least busy of four lanes" | Four stalled `:none` sends open lanes 1 to 4; a fifth queues on the one with fewest queued bytes |
| "an idle lane is finished and its key waits for DONE" | After `idle/3` gives `{:finish, 1}`, a send for the same key gives no command; `done(t, 1)` then opens lane 2 |
| "a stale idle timer does nothing" | Sending again before `idle/3` with the old token gives `[]` |
| "a full table finishes an idle lane for a new key" | `new(1)`: with key a written, sending key b gives `{:finish, 1}`; `done` gives `{:open, 2}` |
| "waiting keys are served in order" | `new(1)`, a stalled, then b and c: b opens before c |
| "leaving ready finishes lanes, then syncs" | With two lanes busy, `:leave` then a default send: no SYNC until both lanes have written and finished; then SYNC with `2`, then the message |
| "work after leaving waits for messages without a lane" | `new(1)`, a stalled, b waiting, `:leave`, default send: b is still sent, and SYNC counts both lanes |
| "no SYNC without lanes" | `:enter`, `:leave` with no lanes opened writes nothing |
| "close syncs, sends CLOSE and finishes" | The last commands are the SYNC write, the CLOSE write and `{:finish, :default}` |
| "DONE for a lane that isn't finishing is an error" | `done(t, 1)` while open, and `done(t, 99)`, give `{:error, :invalid_lane}` |

- [ ] **Step 3: Run them**

Run: `mix test test/quic_record_test.exs test/quic_outbound_test.exs`
Expected: FAIL, modules undefined.

- [ ] **Step 4: Implement**

The approach the tests don't fully determine: `:leave` and `close/2` start *draining*. While draining, every later `send`, `ordering_point` and `close` goes into one `held` queue in order. Draining ends when no message is waiting for a lane and every open lane has its finish issued; then write SYNC with the number of lanes opened so far and replay `held` through the same functions, stopping if another drain starts. `barrier` is the count of default frames sent before the latest `:enter`.

- [ ] **Step 5: Verify and commit**

Run: `mix test test/quic_record_test.exs test/quic_outbound_test.exs`
Expected: PASS.

```bash
git add lib test && git commit -m "Schedule outgoing messages across QUIC lanes"
```

### Task 8: The receiving side

**Files:**
- Create: `lib/node_wire/transport/quic/inbound.ex`
- Test: `test/quic_inbound_test.exs`, `test/quic_lanes_model_test.exs`

**Interfaces:**
- Consumes: `Record`, `Outbound`.
- Produces `Inbound`. `id` is any term the adapter uses for a stream:

```elixir
@type command :: {:read, id} | {:done, pos_integer()}
new(max_lanes, max_receive_bytes, max_packet_bytes) :: t
opened(t, id) :: {[command], t}
data(t, id, binary()) :: {:ok, [command], t} | {:error, :invalid_frame}
finished(t, id) :: {:ok, [command], t} | {:error, :invalid_frame}
allow(t) :: {[command], t}
pop(t) :: {:frame, binary(), [command], t} | {:empty, t}
buffered_bytes(t) :: non_neg_integer()
```

  `{:read, id}` asks for one more chunk of up to 65,536 bytes; it is never issued twice without `data/3` or `finished/2` between.

- [ ] **Step 1: Write failing unit tests**

| Test | Assertions |
| --- | --- |
| "frames split anywhere are reassembled" | A stream of three records fed one byte at a time pops three equal frames |
| "lanes wait until allowed" | A lane's header is read, then no `:read` until `allow/1` |
| "lanes wait for the barrier" | Lane with barrier 2: its frame pops only after two default frames have popped |
| "SYNC holds the default lane until lanes end" | SYNC 1 then a default frame: the frame pops only after lane 1 finished and its frames popped |
| "SYNC opens lanes before ready" | Without `allow/1`, reaching SYNC 1 issues `:read` for lane 1 |
| "DONE follows the last frame" | `{:done, 1}` comes with the pop of lane 1's last frame, or with `finished/2` if none are left |
| "ready lanes take turns" | Lanes a and b with three frames each pop alternately |
| "the budget limits incomplete messages" | Budget 100, two lanes each announcing 80 bytes: only the first is read until its frame pops. `buffered_bytes/1` stays at or below the budget plus one chunk per stream |
| "invalid input is refused" | Each gives `{:error, :invalid_frame}`: a frame longer than `max_packet_bytes`; a duplicate lane number; more than `max_lanes` unfinished lanes; a first record that isn't `:lane`; a lane that ends inside a record; SYNC on a numbered lane |

- [ ] **Step 2: Write the failing model test**

`quic_lanes_model_test.exs` connects an `Outbound` to an `Inbound` with a simulated network: each stream delivers its own bytes in order, in random chunk sizes, with streams interleaved at random; `:done` and `written` are delayed at random. The receiver calls `allow/1` at a random point. For seeds `1..300`, run 100 random operations: sends across `:default`, `:none` and eight keys, `:enter`/`:leave`, idle timers. Then drain and assert:

1. Every message is received exactly once.
2. Messages with the same group and key arrive in the order sent; so do default ones.
3. Nothing sent after an ordering point arrives before anything sent before it.
4. Unfinished lanes never exceed `max_lanes`, tested with 1, 2 and 16.

Print the seed on failure. The file must finish in under 10 seconds; reduce operations before seeds.

- [ ] **Step 3: Run them**

Run: `mix test test/quic_inbound_test.exs test/quic_lanes_model_test.exs`
Expected: FAIL, `Inbound` undefined.

- [ ] **Step 4: Implement `Inbound`**

A lane reserves a message's length once its record header is parsed; reservations that don't fit wait in arrival order and are released when the frame pops.

- [ ] **Step 5: Verify and commit**

Run the command from Step 3. Expected: PASS. If the model finds a fault in `Outbound`, add the smallest failing case to its unit tests before fixing it.

```bash
git add lib test && git commit -m "Reassemble and order messages arriving on QUIC lanes"
```

### Task 9: QUIC options, connecting and the handshake stream

**Files:**
- Create: `lib/node_wire/transport/quic.ex`, `lib/node_wire/transport/quic/options.ex`
- Modify: `lib/node_wire/transport.ex`, `lib/node_wire/config.ex`, `lib/node_wire.ex` (transport type)
- Test: `test/quic_options_test.exs`, `test/transport_quic_test.exs`

**Interfaces:**
- Consumes: `Record`, the behaviour.
- Produces: `NodeWire.Transport.QUIC` with every callback through `recv_control/2` and `send_control/2`; `resolve!({:quic, opts})`. `Options.validate!(keyword(), Config.t()) :: keyword()` returns the full option list for `Quicx.listen/2` or `Quicx.connect/3`.
- `quic.ex` is wrapped in `if Code.ensure_loaded?(Quicx) do ... end`; `options.ex` isn't.

- [ ] **Step 1: Write failing option tests**

- Defaults with `max_lanes` 16: `stream_window: 1_048_576`, `connection_window: 18_874_368`, `max_uni_streams: 34`, `max_bidi_streams: 1`, `datagrams: false`, `alpn: ["nodewire/1"]`. Clients also get `keep_alive_interval: 10_000`, which the user can override, and `timeout` from `tls_handshake_timeout_ms`. Servers get `handshake_timeout` from it and `max_pending_handshakes` from `max_handshakes`.
- Each of `:alpn`, `:max_streams`, `:max_uni_streams`, `:max_bidi_streams`, `:datagrams`, `:early_data`, `:handshake_timeout`, `:max_pending_handshakes` and `:timeout` raises `ArgumentError, "QUIC options managed by NodeWire: [...]"`.
- `connection_window: 1_048_576` raises `ArgumentError` naming the needed 18,874,368. `max_lanes: 300` with default windows raises, since it needs more than 268,435,456.
- `tcp_user_timeout_ms: 1000` with QUIC raises `ArgumentError`, mentioning `:tcp_user_timeout_ms`.
- Mixing up transports is explained: `options: [verify: :verify_none]` on QUIC raises `ArgumentError` mentioning `verify: :none`.
- `inspect(config)` contains no `:key` or `:cert` value.

- [ ] **Step 2: Write failing adapter tests**

Repeat from Task 1 for QUIC: "frames cross in both directions" with `send_control/2` and `recv_control/2`, transferring the server side to another process after `handshake/2`. Also:
- "connect errors are classed": untrusted CA and wrong hostname give `:tls_verification_failed`; no server gives `:connect_failed` within the deadline.
- "IPv6 and IP hosts work": server `ip: "::1"`, client host `"::1"` with `verify: :none`.
- "a wrong preface is refused": a raw `Quicx` client sending `"HELLO"`, or a preface with version 2, makes `recv_control/2` return `{:error, :invalid_handshake, _}`.
- "a silent client times out": a raw client that opens no stream gives `{:error, :timeout, _}` within the given time.
- "oversized handshake records are refused before their body is read": a length above `max_handshake_packet_bytes` gives `{:error, :invalid_handshake, _}`.

- [ ] **Step 3: Run them**

Run: `mix test test/quic_options_test.exs test/transport_quic_test.exs`
Expected: FAIL.

- [ ] **Step 4: Implement**

- The client opens the control stream, the server accepts it, on the first `send_control/2` or `recv_control/2`. That keeps streams out of ownership transfers. Each side writes its preface first. Set the control stream's priority to 2.
- Reads during the handshake are passive; leftover bytes are kept.
- `{:tls, detail}` maps to `:tls_verification_failed` for `:bad_certificate`, `:unsupported_certificate`, `:certificate_revoked`, `:certificate_expired`, `:certificate_unknown`, `:unknown_ca` and `:handshake_failure`, otherwise to `:tls_handshake_failed`. Everything else maps to `:connect_failed`.
- `accept/1` polls with `Quicx.accept(endpoint, 5_000)`: `:timeout` polls again, `:closed` is `{:error, :closed}`, `{:tls, _}` and other peer failures are `{:refused, :tls_handshake_failed}`. `handshake/2` returns the connection unchanged, as quicx has already finished it.
- `resolve!/1` without quicx raises `ArgumentError, "the :quic transport needs {:quicx, \"~> 0.1.3\"} in your dependencies"`.

- [ ] **Step 5: Verify and commit**

Run: `test/run_parallel.sh`
Expected: PASS.

```bash
git add lib test && git commit -m "Connect and shake hands over QUIC"
```

### Task 10: Messages over QUIC, and the shared suite

**Files:**
- Modify: `lib/node_wire/transport/quic.ex`, `test/support/tls.ex`, `test/test_helper.exs`, `test/run_parallel.sh`, the test files listed below
- Create: `test/support/udp_proxy.ex`, `test/quic_lifecycle_test.exs`

**Interfaces:**
- Consumes: `Outbound`, `Inbound`.
- Produces: the remaining `Transport.QUIC` callbacks. Its own messages are `{:quicx, _, _}`, `{:quicx_reply, _, _}` and `{:nodewire_quic, _, _}`.
- Produces: `TestTLS.transport(:server | :client, port, extra_options \\ [])`, which reads `NODEWIRE_TRANSPORT` (`tls` by default, or `quic`). `TestUdpProxy.start(server_port, bytes_per_second: n | :infinity, delay_ms: n) :: {pid, port}` and `TestUdpProxy.block(pid)`.

- [ ] **Step 1: Share the existing suite**

`TestTLS.server_opts/2` and `client_opts/3` use `transport/3`. Tag with `@moduletag :shared`: `lifecycle`, `loopback_tls`, `recovery`, `reconnect`, `handler_send`, `observability`, `message_size`, `protocol_limits`, `ordering`. Inside them, tag `:tls_only` the tests that use `:ssl`, `:gen_tcp` or TLS option names directly, and give the reserved-message test a per-transport list of fake messages (for QUIC, `{:quicx, :fake, :fake}` and `{:quicx_reply, :fake, :fake}`). With `NODEWIRE_TRANSPORT=quic`, `test_helper.exs` runs only `:shared` and excludes `:tls_only`. `run_parallel.sh` runs the QUIC pass as a fifth process beside the four parts.

- [ ] **Step 2: Write `quic_lifecycle_test.exs`**

| Test | Assertions |
| --- | --- |
| "blocked UDP is reported and retried" | With the proxy blocked, `Client.status/1` gives `:connect_failed` within the TLS deadline plus 500 ms, and a second attempt follows |
| "a client returns after the server restarts on the same port" | Stop and start the server on a fixed port; a new `:ready` arrives with a different connection ID |
| "a full server answers server_busy" | `max_connections: 1`: the second client's reason is `:server_busy`, and `:connection_refused` is emitted with `:max_connections` |
| "a refused client learns why" | Through a proxy with 50 ms delay, bad credentials give the client `:authentication_failed`, not `:transport_closed` |
| "messages sent before a graceful close arrive" | A handler returns 20 sends across three keys, then `{:close, :normal}`: all 20 arrive, and the peer's reason is `:normal` |
| "a graceful close is bounded" | With the proxy blocked, `Server.disconnect/3` returns within 2 s, and the identity can be claimed before that |
| "lanes sent before authentication are ignored" | A raw client opens a lane with a valid frame, then sends a refused HELLO: no handler message callback runs |
| "a quiet connection stays open" | Both heartbeats `nil`, server `max_idle_timeout: 500`, client `keep_alive_interval: 100`: still ready after 1.5 s |

- [ ] **Step 3: Run them**

Run: `NODEWIRE_TRANSPORT=quic mix test; mix test test/quic_lifecycle_test.exs`
Expected: FAIL.

- [ ] **Step 4: Implement the data path**

- `activate/1` creates `Outbound` with the peer's `max_lanes` and `Inbound` with our limits, opens the default lane (priority 1; other lanes 0), then arms the control stream, `active_streams` and `notify_close`.
- `{:write, target, ref, data}` becomes `send_async/3` pieces of at most 262,144 bytes, each with `send_timeout_ms`. The last piece's reply gives `{:sent, ref}` and calls `Outbound.written/2`. Any error gives `{:send_failed, ref}`, or `{:closed, :transport_closed}` without a ref.
- `{:open, n}` uses `open_stream(conn, :uni, 0)`. Without credit, keep that lane's commands and retry every 10 ms with a `:nodewire_quic` message.
- `{:read, id}` becomes `setopts(stream, active: :once)`.
- After `next/1`, deliver one frame from `Inbound.pop/1`. If one is ready immediately, send yourself a `:nodewire_quic` message instead of returning it, so other mailbox messages get a turn. Heartbeats on the control stream are delivered at once, without `next/1`.
- `close/3` with a frame before `activate/1`: accept the control stream if needed, write the preface and frame there, finish it, then `wait_closed/2` within the timeout.
- `close/3` with a frame after `activate/1`: run `Outbound.close/2`, keep processing the connection's messages, then `wait_closed/2`, all within the timeout; then `Quicx.close/1`. With `nil`, close at once.
- `await/1` receives only `{:quicx_reply, ref, _}` for its own outstanding writes.

- [ ] **Step 5: Verify and commit**

Run: `test/run_parallel.sh`
Expected: PASS on both transports.

```bash
git add lib test && git commit -m "Carry messages over QUIC lanes and run the shared tests on both transports"
```

### Task 11: Isolation and hostile peers

**Files:**
- Test: `test/quic_isolation_test.exs`, `test/quic_hostile_test.exs`
- Modify: `lib/node_wire/transport/quic*.ex` if a test finds a fault

**Interfaces:**
- Consumes: `TestUdpProxy`, `OrderedProtocol`.

- [ ] **Step 1: Write the isolation tests**

- "a large transfer doesn't hold up other messages or heartbeats": proxy at 4 MB/s with 10 ms delay; server `receive_timeout_ms: 1_000`, client `send_interval_ms: 200`. Send a 16,000,000-byte `:chunk`, then ten `:job` messages 100 ms apart. Every job arrives within 500 ms of being sent, all before the chunk, and the connection stays up until the chunk arrives.
- "two keys share the link": two 4 MB chunks with different keys and one small chunk with a third, sent last: the small one arrives first.
- "large messages in both directions at once complete": 8 MB each way with `stream_window: 65_536`, both arrive within 20 s.

The proxy drops packets once more than 256 KiB is queued, so congestion control sees a real slow link.

- [ ] **Step 2: Write the hostile peer tests**

A raw `Quicx` client completes a valid handshake, then does one of the following. In each case the server closes only that connection, and another client keeps working: more lanes than `max_lanes`; a frame record of 4 GB; a repeated lane number; DONE for a lane never opened; an unknown record type; resetting a lane.

"an impossible SYNC costs bounded memory": the client sends SYNC 1000, then default frames for 2 s. The server session's `Inbound.buffered_bytes/1` stays at or below `max_receive_bytes` plus `max_packet_bytes` plus 64 KiB per stream, heartbeats still count, and no later default message is delivered.

- [ ] **Step 3: Run, fix and commit**

Run: `mix test test/quic_isolation_test.exs test/quic_hostile_test.exs`
Expected: PASS. If the isolation test fails, report measurements rather than loosening its limits.

```bash
git add lib test && git commit -m "Test QUIC isolation and hostile peers"
```

### Task 12: Compatibility and optional dependency checks

**Files:**
- Create: `test/compat/old_peer.exs`, `test/compat/run.sh`, `test/compat/no_quicx.exs`
- Modify: `.github/workflows/ci.yml`

- [ ] **Step 1: Test against 0.1.3**

`run.sh` starts `old_peer.exs`, which uses `Mix.install([{:node_wire, "== 0.1.3"}])`, in a separate VM. Check both pairings over TLS: old client with new server, and new client with old server. Each exchanges `:command`, `:progress` and `:result` using the same protocol definition, then closes gracefully with reason `:normal`. Exit non-zero on failure or after 60 s.

- [ ] **Step 2: Test without quicx**

`no_quicx.exs` uses `Mix.install([{:node_wire, path: repo}])`, which leaves out optional dependencies. It checks that `Code.ensure_loaded?(Quicx)` is false, that a TLS pair becomes ready, and that `{:quic, _}` raises the message from Task 9.

- [ ] **Step 3: Update CI**

The test job runs `test/run_parallel.sh`. The checks job adds `mix compile --no-optional-deps --force --warnings-as-errors`, `test/compat/run.sh` and `elixir test/compat/no_quicx.exs`.

- [ ] **Step 4: Verify and commit**

Run: `test/compat/run.sh & a=$!; elixir test/compat/no_quicx.exs & b=$!; wait $a && wait $b; echo $?`
Expected: `0`.

```bash
git add test .github && git commit -m "Check compatibility with 0.1.3 and builds without quicx"
```

### Task 13: Documentation and version

**Files:**
- Create: `guides/transports.md`, `guides/ordering.md`
- Modify: `README.md`, `CHANGELOG.md`, `mix.exs`, `lib/node_wire.ex`, `lib/node_wire/{conn,handler,protocol}.ex`, `guides/{tls,sending-messages,connection-lifecycle,telemetry,handlers-and-phases,getting-started}.md`

- [ ] **Step 1: Write the guides**

`transports.md`: how to choose, both configurations, adding `quicx` and its supported platforms, opening the UDP port, option differences (`verify`), what replaces `tcp_user_timeout_ms`, what `send_timeout_ms` means on QUIC, memory per connection (18 MiB window, 64 MiB send queue), and that one server uses one transport.

`ordering.md`: the spec's guarantee table, keys, phases as ordering points, the 16-lane cap, and this warning in a callout: *TLS delivers everything in order, so it won't reveal a message that wrongly opts out. Test on QUIC.*

- [ ] **Step 2: Update the rest**

- README: "Each agent has one connection, and its messages arrive in order unless you [say otherwise](guides/ordering.md)." Mention QUIC under security and installation. Update the `mix.exs` description, which says "over TLS".
- Module docs: `:transport`, `:key`, the new limits and `Conn.transport`.
- Handler docs: `handle_sent/3` runs after its own message is written, and later messages may already have been sent.
- Telemetry guide: `transport` and `order` metadata.
- Changelog `0.2.0`: Added (QUIC, `order:`, `key:`, limits, metadata). Changed (`handle_sent/3` timing; `:socket_write` measures until the transport accepts the message). State that TLS endpoints work with 0.1.x and existing protocols need no changes.
- `mix.exs`: version `0.2.0`, both guides in `extras`.

- [ ] **Step 3: Verify**

Paste the ordering guide's example into a script and run it on both transports.

Run: `mix format --check-formatted && mix docs --warnings-as-errors && test/run_parallel.sh && mix hex.build`
Expected: all succeed, and the package lists `quicx` as optional.

- [ ] **Step 4: Commit**

```bash
git add README.md CHANGELOG.md mix.exs lib guides && git commit -m "Document transports and ordering for 0.2.0"
```

Publishing is left to the author.
