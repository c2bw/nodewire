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
