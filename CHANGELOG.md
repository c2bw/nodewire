# Changelog

Changes to NodeWire are recorded here. Entries describe the published package's
public API and behavior; internal refactors are included when they affect users.

## Versioning and compatibility

- Before 1.0, minor releases may introduce breaking changes to the documented
  public API. Patch releases preserve that API. Review this changelog before
  upgrading to a new minor release.
- The Hex package version tracks the library API. Each `NodeWire.Protocol`
  version tracks an application's message contract; incompatible message
  changes require a new protocol version. Both peers must offer a matching
  version and codec, with the required capabilities.
- The NodeWire wire envelope has its own version, currently 1. A package update
  does not by itself change application protocol versions or the wire envelope.
- Functions and modules hidden from the API documentation are implementation
  details and are not covered by the public API compatibility policy.

## 0.2.3 - Unreleased

Everything new is optional. Agents and servers on 0.2.3 work with those on 0.1 and 0.2.

### Added

- **Asking for a reply:** `NodeWire.Server.call/4` and `NodeWire.Client.call/3` send a message
  and wait for the answer. Declare the answer with `reply:` in the protocol, and give it in the
  new handler callback `handle_call/4`, or later with `NodeWire.Connection.reply/3`. Peers
  before 0.2.3 give `{:error, :not_supported}`. See
  [Asking for a reply](guides/sending-messages.md#asking-for-a-reply).
- **Describing messages once:** `from:` in the protocol says which side sends a message. If
  every message has it, the `phases` option can be left out. `validate:` names a function that
  checks payloads on both sides, so handlers needn't. See
  [Protocols and validation](guides/protocols.md).
- **Following agents:** `NodeWire.Server.subscribe/1` returns the current connections and
  reports every change, including connections lost when a part of the server restarts. See
  [Following agents](guides/connection-lifecycle.md#following-agents).
- **Your own data on a connection:** `conn.metadata`, set by `authenticate/3` or the
  `:put_metadata` action.
- `NodeWire.Server.broadcast/3` sends to many agents at once.
- The `:local` transport connects endpoints in one node, for tests without certificates or
  ports. See [Testing](guides/testing.md).
- `mix node_wire.gen.certs` and `NodeWire.Certs` create certificates for development.
- `NodeWire.Connection.send/3` and `NodeWire.Connection.close/2` are now documented, and
  `NodeWire.Connection.call/3` is new.
- The telemetry event `:call_finished`, and the limit `:max_calls`.

### Changed

- If a server's listener fails, it is replaced without restarting the rest of the server.
- `lifecycle_observer` also gets `:disconnected` for connections that end because a part of the
  server failed.
- Unknown options of `message` in a protocol raise when it is compiled. They were ignored.

## 0.2.2

### Added

- One server can accept both TLS and QUIC clients: `transport: [tls: [...], quic: [...]]`.
  They share one list of identities, so `NodeWire.Server.send/4` finds an agent on either.
  If one transport fails, agents on the other stay connected. See
  [Using both](guides/transports.md#using-both).
- `NodeWire.Server.port/2` returns the port of a given transport.
- A client can fall back to another transport if it can't reach the server, for example
  where UDP is blocked: `transport: [quic: [...], tls: [...]]`. With a single transport,
  nothing changes. See [Falling back](guides/transports.md#falling-back). The new telemetry
  event `:transport_fallback` reports it.

### Changed

- When a handler returns `{:stop, reason, state}`, the other side gets the reason `:normal`
  instead of `:transport_closed`. Clients reconnect as before, unless their
  `:reconnect_policy` makes `:normal` permanent.

### Fixed

- On TLS, messages sent just before a handler returned `{:stop, reason, state}` could be
  lost if the other side was sending at that moment.

## 0.2.1

### Added

- `NodeWire.Server.reload_certs/1` makes new connections use renewed certificate files,
  without closing existing connections. On QUIC, this previously needed a restart.
- A server that stops tells its clients. `NodeWire.Client.status/1` and
  `handle_disconnect/3` then give the reason `:server_shutdown` instead of
  `:transport_closed`, for clients on older versions too. They reconnect as before, unless
  their `:reconnect_policy` makes `:server_shutdown` permanent, so check that if you set it.

### Changed

- `NodeWire.Client.disconnect/1`, `NodeWire.Client.reconnect/1` and stopping a client or
  server now give messages already sent about a second to arrive, on both transports. They
  usually return at once, but can take up to 1.5 seconds if the peer is slow or gone.
- When a client is stopped, or told to disconnect or reconnect, the server's
  `handle_disconnect/3` and `:lifecycle_observer` get the reason `:client_shutdown` instead
  of `:transport_closed`.
- A TLS endpoint without a usable `:host` or `:port` raises when it is configured. Clients
  used to retry forever with `:callback_failed`.
- A connection that exceeds the handshake's `timeout_ms` on a server now emits
  `:handshake_rejected`, or `:connection_refused` if `authenticate/3` or
  `handle_negotiated/2` is still running. Both have the reason `:handshake_timeout`.
  Previously it left no trace.

### Fixed

- Messages for which `send` had returned `:ok` could be lost when a connection ended in an
  orderly way. On QUIC, this happened when you disconnected a client or stopped either
  side. On TLS, it could happen with any ending, including a `:close` action, if the side
  that ended the connection had incoming messages it hadn't read. Messages can still be
  lost after an error, or if a process is killed or crashes.
- On TLS, a client turned away by a full server could see `:transport_closed` instead of
  `:server_busy`.
- `NodeWire.Server.disconnect/3` returned `{:error, {:outcome_unknown, :timeout}}` after 5
  seconds if a TLS client was hanging. It now takes about a second and returns `:ok`.

## 0.2.0

Connections can now run over QUIC, and messages can opt out of waiting for each other.
TLS remains the default choice. Existing protocols and settings need no changes, and
TLS endpoints work with 0.1.x in both directions.

### Added

- QUIC, with `transport: {:quic, options}` and the optional `quicx` dependency. The
  "Choosing a transport" guide explains when to use it. `:send_timeout_ms` defaults to
  15,000 there, and limits the time without progress instead of a whole message. On TLS
  it stays at 5,000.
  When a connection ends on QUIC, messages sent just before can be lost although `send`
  returned `:ok`, for example if you stop the client or server. Finish with a `:close`
  action or `NodeWire.Server.disconnect/3`, which give them up to a second to arrive.
- `order:` on protocol messages, and `key:` on `send` and `:send` actions, choose which
  messages must stay in order. This only makes a difference on QUIC. See the "Ordering"
  guide.
- Limits: `:max_lane_pending_messages` and `:max_lane_pending_bytes` for sends with the
  same order and key, and `:max_lanes` and `:max_receive_bytes` for QUIC. On QUIC, a
  handler's own sends wait when they exceed these or the `:max_pending_*` limits.
- `message_order/0` on protocol modules.
- `transport` in `NodeWire.Conn` and in the metadata of every telemetry event, and
  `order` in that of `:socket_write`, `:send_accepted` and `:message_received`.

### Changed

- `handle_sent/3` still runs before `send` returns, but later messages may already have
  been sent. In practice this only shows on QUIC.
- `:socket_write` telemetry measures until the transport accepts the message.
- When a send closes the connection, its caller gets the error before
  `handle_disconnect/3` runs and before the socket closes.
- `send` and `notify` return `{:error, :stale_connection}` while a connection is closing,
  instead of `{:error, {:outcome_unknown, :connection_lost}}`.
- When an action returned by a callback crashes, for example because
  `handle_phase_change/4` raises, `handle_disconnect/3` receives the state that callback
  returned instead of the one before it. It now also runs if the action came from
  `handle_negotiated/2`; previously it was skipped and `:handshake_rejected` was emitted.

### Fixed

- Crash reports of a connection no longer include the last message it received or its
  log, which could contain payloads.
- A heartbeat that arrived while a handler was busy now counts before the timeout does.
  Previously the connection could close with `:heartbeat_timeout` although heartbeats
  were arriving in time. On TLS, a heartbeat behind messages that haven't been read yet
  still doesn't count.

## 0.1.3

Agents now recover from more failures, and busy servers accept them faster. Check
these before upgrading:

- Clients retry after every failure. If you relied on one stopping, mark it
  `:permanent` in `:reconnect_policy`.
- Unknown or misplaced options raise at startup.

### Added

- `initial_interval_ms` in `:reconnect`: the longest wait before the first retry.
- `:connection_refused` telemetry when a server turns a connection away because TLS
  failed or a limit was reached.
- Socket options without a value, such as `:inet6`, are accepted in the transport
  `:options`.

### Changed

- Clients retry after every failure by default, including handler crashes, refused
  credentials, failed certificate checks and incompatible protocols. Previously these
  stopped the client until `NodeWire.Client.reconnect/1` was called.
- `:reconnect_policy` applies to every reason, and to a `NodeWire.Error` by its `code`.
- Retry delays start at up to one second and double up to `interval_ms`, with some
  randomness. Previously every retry waited exactly `interval_ms`.
- Unknown options raise `ArgumentError`, as do `:reconnect`, `:reconnect_policy` and
  `:tcp_user_timeout_ms` on a server and `:lifecycle_observer` on a client. They were
  ignored before.
- Servers queue up to 1,024 incoming connections instead of 5, subject to the
  operating system's limit, and `:max_handshakes` defaults to 1,024 instead of 128.
  Large groups of agents reconnect much faster.
- `:nodelay` is on by default, which removes a delay of about 40 ms when small messages
  are sent in a row.

### Fixed

- A server that can't open its port reports the cause, such as `:eaddrinuse`, instead
  of `:tls_configuration_failed`.
- TLS failures unrelated to the certificate, such as no shared TLS version, are
  reported as `:tls_handshake_failed` instead of `:tls_verification_failed`.

## 0.1.2

### Added

- `tcp_user_timeout_ms` for clients on Linux: how long sent data may go
  unacknowledged before the connection closes.

### Changed

- On Linux, clients now drop a connection to a server that vanished silently after
  about 40 seconds by default, instead of 15 minutes or more. Set
  `tcp_user_timeout_ms: nil` for the old behavior.
- JSON messages with long arrays decode several times faster.

## 0.1.1

Mostly reliability fixes. Three changes can affect existing applications, so check
them before upgrading:

- JSON `nil` and `null` are handled differently.
- Unknown names in `:limits` raise at startup.
- Generated `decode/1` functions no longer cap input at 16 MiB.

### Fixed

- Clients now retry after a `:duplicate_identity` rejection instead of stopping
  permanently. After a network drop, the server can hold the lost connection
  until its heartbeat timeout, which previously left the client disconnected.
  Set `reconnect_policy: %{duplicate_identity: :permanent}` to stop instead.
- Servers keep existing connections when accepting a new one fails temporarily,
  for example when the VM runs out of file descriptors. The listener logs a
  warning and retries; previously the whole server restarted.
- JSON messages above 16 MiB are accepted when `:max_packet_bytes` allows them.
  Generated `decode/1` functions no longer impose a 16 MiB limit with either
  codec; bound untrusted input before calling them directly.
- JSON payloads the receiver would reject for depth, collection size or
  duplicate keys now fail to encode. Sends return `{:invalid_outbound, error}`
  before writing; previously they returned `:ok` and the connection closed.
- A HELLO above `:max_handshake_packet_bytes` now fails on the client: at startup
  when protocols and capabilities alone exceed it, otherwise with
  `:invalid_handshake`. Previously the client retried forever with
  `:transport_closed`.
- Clients no longer terminate a connecting session with `:handshake_timeout`
  when the TLS deadline expires just as the TLS connection completes.
- The JSON codec sends `nil` as `null` instead of the string `"nil"`, and decodes
  `null` as `nil` instead of `:null`. Update validators that match `:null` or
  `"nil"`. Until both peers are upgraded, an older sender still sends `"nil"` and
  an older receiver sees `:null`.
- Clients reconnect after a socket write fails. The connection now closes with
  `:transport_closed`; previously a failed `send` closed it with `:send_failed`,
  and a failed handler send with an undocumented tuple, and neither was retried.
- Invalid or oversized sends returned by a handler still close the connection, but
  report the `NodeWire.Error` to the lifecycle observer, telemetry and
  `NodeWire.Client.status/1` instead of `:internal_error` or a tuple.
- `:frame_rejected` telemetry carries the failure instead of `:internal_error`.
- `:phase_changed` telemetry is emitted once per transition. Transitions to a phase
  other than ready previously emitted it twice.

### Added

- `:send_timeout_ms` sets how long a socket write may block before the connection
  closes. The default remains 5,000 ms. The "Sending messages" guide explains how to
  choose it and the heartbeat timeout for large messages on slow links.

### Changed

- Unknown names in `:limits` raise `ArgumentError` instead of being ignored.
- `:max_pending_bytes` defaults to `:max_packet_bytes` when that is above 16 MiB.

## 0.1.0

Initial release.

### Added

- TLS client and server endpoints with server certificate verification and
  hostname matching enabled by default on clients, and application-defined
  authentication.
- Compile-time protocol declarations, version and capability negotiation, and
  Erlang external term format (ETF) and JSON application codecs. Endpoints
  support up to eight configured protocol versions and reject larger sets at
  startup.
- Handler callbacks for authentication, payload validation, messages and
  lifecycle events, with ordered send, phase-transition and close actions.
- Explicit application phases, readiness deadlines and heartbeat timers.
- Supervised server connections with identity routing and duplicate-identity
  rejection; persistent clients with configurable reconnect behavior and fresh
  handler state for each connection attempt.
- Per-connection message and byte admission limits shared by public sends and
  instance-scoped asynchronous notifications. Sends distinguish local write
  success, pre-write rejection and unknown delivery outcomes. Application
  messages are never automatically replayed.
- Structured failure metadata, lifecycle observation, and telemetry for
  admission, queue wait, callbacks and socket writes, excluding payloads and
  credentials from emitted metadata.
- Public API documentation and types, a local TLS quickstart, and MIT licensing.

### Requirements

- Elixir 1.18 or later and Erlang/OTP 27 or later.
- The `:telemetry` package. JSON uses OTP's built-in `:json` module, including
  for control messages when the application codec is ETF.
