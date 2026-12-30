# Telemetry

NodeWire emits [`:telemetry`](https://hexdocs.pm/telemetry) events named
`[:node_wire, event]`:

```elixir
:telemetry.attach(
  "log-closed-connections",
  [:node_wire, :connection_closed],
  fn _event, _measurements, metadata, _config ->
    IO.inspect({metadata.role, metadata.reason}, label: "connection closed")
  end,
  nil
)
```

Handlers run inside the process that emits the event, so keep them fast.

## Metadata

Every event has `connection_id`, `server` (the endpoint name, on clients too),
`role`, `transport` (`:tls`, `:quic` or `:local`), `phase`, `protocol_id`, `protocol_version` and
`reason`. Values that don't apply are `nil`. Payloads, credentials and ordering keys are
never included.

## Performance events

| Event | Measurements | Extra metadata |
| --- | --- | --- |
| `:queue_wait` | `duration`, `queue_depth` | |
| `:callback` | `duration`, `queue_depth` | `callback`, and `message_type` for message callbacks |
| `:send_attempted` | | |
| `:socket_write` | `duration`, `queue_depth`, `bytes` | `message_type`, `order` |
| `:send_accepted` | `bytes` | `message_type`, `order` |
| `:message_received` | `bytes` | `message_type`, `order` |
| `:call_finished` | `duration` | `message_type` |
| `:admission_accepted` | `pending_messages`, `pending_bytes` | |
| `:admission_rejected` | `pending_messages`, `pending_bytes`, `bytes` | |

`:queue_wait` is the time a request waits before the connection handles it.
`:admission_rejected` means a caller got `{:error, :busy}`. Durations are in native
time units; convert them with `System.convert_time_unit/3`.

`:call_finished` is emitted by the side that [asked](sending-messages.md#asking-for-a-reply).
Its `reason` is `nil` if an answer came, and otherwise `:timeout`, `:connection_lost`,
`:not_supported`, or `:caller_gone` if the caller exited.

`order` is what the protocol [declares](ordering.md): a group name, `:none` or
`:default`.

Each send emits `:send_attempted` when it is handed to the transport. `:socket_write`
follows once the transport has accepted or failed to write it, and its `duration`
covers the time between them, including any wait behind other messages. Then comes
`:send_accepted` or `:send_ambiguous`. A send that is lost because its connection ends
may emit nothing after `:send_attempted`.

## Lifecycle events

These have no measurements. Failures are described in `reason`.

| Event | When |
| --- | --- |
| `:tls_connected` | TLS is established, on QUIC too |
| `:connection_refused` | A server turned a connection away before or during the handshake |
| `:handshake_started`, `:handshake_accepted`, `:handshake_rejected` | During authentication and negotiation |
| `:connected`, `:phase_changed`, `:ready` | The connection makes progress |
| `:readiness_timeout`, `:heartbeat_timeout` | A deadline passes |
| `:frame_rejected` | An incoming frame closes the connection, including a normal close from the peer |
| `:send_ambiguous` | A write or its `handle_sent/3` callback fails |
| `:connection_closed` | The connection ends |
| `:transport_fallback` | A client couldn't reach the server on `transport`, and [tries the next](transports.md#falling-back) |
| `:reconnect_scheduled` | A client will retry |

`:connection_refused` has the reason `:tls_handshake_failed`, `:max_handshakes`,
`:max_connections` or `:handshake_timeout`. The last means that `authenticate/3` or
`handle_negotiated/2` took too long. The two before it mean a [limit](https://hexdocs.pm/node_wire/NodeWire.html#module-limits)
was reached. Port scans and load balancer health checks also cause
`:tls_handshake_failed`. On QUIC, clients that stall while connecting, or that are
refused early because of `max_handshakes`, don't emit it.

All events are also logged at debug level.
