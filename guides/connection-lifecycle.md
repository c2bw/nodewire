# Connection lifecycle

1. **Connect:** the client opens a TLS connection.
2. **Authenticate:** it sends the credentials from `handshake_data/2`, and the
   server's `authenticate/3` returns an identity.
3. **Negotiate:** both sides agree on a protocol version and capabilities, then
   `handle_negotiated/2` runs.
4. **Ready:** your handlers move through any setup [phases](handlers-and-phases.md#phases)
   until the connection is ready.

`NodeWire.Client` repeats this whenever the connection is lost. Starting an
endpoint doesn't wait for any of it.

## Checking connections

```elixir
NodeWire.Client.status(MyApp.AgentClient)
NodeWire.Server.connections(MyApp.AgentServer)
NodeWire.Server.connection(MyApp.AgentServer, "agent-01")
```

These return `NodeWire.Conn` snapshots, which can be out of date immediately. Check
that `phase` is your ready phase before sending work.

To be told about changes on a server, set `lifecycle_observer` to a PID or
registered name. It receives:

```elixir
{:nodewire, :connected | :ready | :disconnected, conn, reason}
```

These messages aren't guaranteed to arrive, so compare with `connections/1` from
time to time if you keep your own list.

## Reconnecting

Clients retry every 20 seconds by default:

```elixir
reconnect: [enabled: true, interval_ms: 20_000]
```

Whether a client retries depends on why the connection ended:

| Reason | Retries? | Can be changed? |
| --- | --- | --- |
| `:transport_closed`, `:connect_failed`, `:server_busy` | Yes | Yes |
| `:handshake_timeout`, `:readiness_timeout`, `:heartbeat_timeout` | Yes | Yes |
| `:duplicate_identity` | Yes | Yes |
| `:normal`, `:server_shutdown` (closed by the server) | Yes | Yes |
| `:authentication_failed`, `:tls_verification_failed` | No | No |
| `:incompatible_protocol`, `:missing_capabilities`, `:invalid_handshake` | No | No |
| Other reason atoms, such as `:application_rejected` | No | Yes |
| A `NodeWire.Error`, such as a rejected message | No | No |

Change the default for a reason with `reconnect_policy`:

```elixir
reconnect_policy: %{duplicate_identity: :permanent, maintenance: :transient}
```

A client handler can use its own reason, such as `:maintenance`, by returning
`{:stop, :maintenance, state}`. Reasons not in the policy become
`:application_rejected`.

After a permanent failure, call `NodeWire.Client.reconnect/1` to try again.
`NodeWire.Client.disconnect/1` stops a client until then.
`NodeWire.Server.disconnect/3` closes the current connection with `:normal`, so the
client comes back. If you pass a reason of your own, the client sees
`:protocol_error` and doesn't retry.

## Identities

Each identity can have one connection at a time. A second one is refused with
`:duplicate_identity`, and the first is left alone.

After a network drop, the server may hold the old connection until its heartbeat
timeout. The client is refused until then and keeps retrying. To recover faster,
lower the client's `interval_ms` or the server's heartbeat timeout.

## Heartbeats

Clients send a heartbeat every 10 seconds, and servers close connections that go 30
seconds without one. Other traffic doesn't count. Set either value to `nil` to turn
it off:

```elixir
heartbeat: [send_interval_ms: 10_000, receive_timeout_ms: nil]
```

## Detecting a lost server

A server can vanish without closing the connection, for example after a power
failure. On Linux, clients drop the connection once data they sent has gone
unacknowledged for 30 seconds. An idle client only sends heartbeats, so noticing can
take about 40 seconds with the default interval. Change the limit on the client:

```elixir
tcp_user_timeout_ms: 10_000
```

If `send_timeout_ms` is above 30 seconds, the default rises to match it. `nil` turns
the check off, and the operating system may then take 15 minutes or more. That is
also what happens on systems other than Linux, where this setting has no effect.

This doesn't catch a server program that hangs while its machine keeps running. To
catch that too, on any system, set the `heartbeat` option's `send_interval_ms` on the
server and `receive_timeout_ms` on the client.

## Failure details

Rejected messages, invalid sends from a handler and callback exceptions are
reported as a `NodeWire.Error` with a `stage` and a `code`. Exception messages,
payloads and credentials are left out. The side that failed sees the error; its
peer usually sees only `:transport_closed`.
