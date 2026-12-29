# Connection lifecycle

1. **Connect:** the client opens a [TLS or QUIC](transports.md) connection.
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

A client that loses its connection, or can't make one, keeps trying. The first retry
comes within a second. Each later wait is about twice as long, up to 20 seconds, and
partly random so that agents don't all return at once:

```elixir
reconnect: [initial_interval_ms: 1_000, interval_ms: 20_000]
```

The delay starts over once a connection has lasted at least `interval_ms`. Set
`enabled: false` to turn retries off.

`NodeWire.Client.status/1` shows why the last connection ended:

| Reason | Meaning |
| --- | --- |
| `:connect_failed`, `:transport_closed` | The server couldn't be reached, or the connection was lost |
| `:tls_verification_failed` | The server's certificate wasn't accepted |
| `:tls_handshake_failed` | TLS failed for another reason, such as no shared TLS version |
| `:authentication_failed`, `:duplicate_identity` | The server refused this client |
| `:incompatible_protocol`, `:missing_capabilities` | No shared [protocol version](protocols.md#changing-a-protocol) or capability |
| `:invalid_handshake` | The two sides couldn't understand each other's setup messages |
| `:server_busy` | The server has reached `max_connections` |
| `:handshake_timeout`, `:readiness_timeout`, `:heartbeat_timeout` | A deadline passed |
| `:server_shutdown` | The server is stopping or restarting |
| `:normal`, `:protocol_error` | The server closed the connection |
| `:application_rejected` | Your handler returned `{:stop, reason, state}` or refused to connect |
| A `NodeWire.Error` | A message was rejected or a callback crashed |

On the server, `handle_disconnect/3` gets `:client_shutdown` when the client was stopped, or
told to disconnect or reconnect.

### Giving up

To stop retrying after a particular reason, mark it as permanent:

```elixir
reconnect_policy: %{authentication_failed: :permanent, maintenance: :permanent}
```

- For a `NodeWire.Error`, use its `code`. That is the callback's name after a crash,
  such as `:handle_message`.
- A handler can use its own reason, such as `:maintenance` above, by returning
  `{:stop, :maintenance, state}`. Reasons not in the policy become
  `:application_rejected`. The other side only sees `:transport_closed`. Messages sent
  before the stop still arrive if they can within about a second, but on TLS they can be
  lost if the other side is sending at that moment. Return a `:close` action to avoid that.

Clients retry after `:server_shutdown` like after any other reason. Don't make it
permanent if your server comes back after a deploy, or its agents will stay offline.

After a permanent failure the client process keeps running but stays offline until you
call `NodeWire.Client.reconnect/1`. `NodeWire.Client.disconnect/1` also stops a client
until then. `NodeWire.Server.disconnect/3` only closes the current connection.

## Identities

Each identity can have one connection at a time. A second one is refused with
`:duplicate_identity`, and the first is left alone.

After a network drop, the server may hold the old connection until its heartbeat
timeout. The client is refused until then and keeps retrying. To recover faster,
lower the client's `interval_ms` or the server's heartbeat timeout.

## Heartbeats

Clients send a heartbeat every 10 seconds, and servers close connections that go 30
seconds without one. Other traffic doesn't count. Set either value to `nil` to turn it
off:

```elixir
heartbeat: [send_interval_ms: 10_000, receive_timeout_ms: nil]
```

On TLS, heartbeats wait behind messages. A
[large message](sending-messages.md#large-messages-on-slow-links) can delay them, and so
can a [slow handler](handlers-and-phases.md#doing-slow-work) on the receiving side.

## Detecting a lost server

A server can vanish without closing the connection, for example after a power
failure. On TLS, clients on Linux drop the connection once data they sent has gone
unacknowledged for 30 seconds. An idle client only sends heartbeats, so noticing can
take about 40 seconds with the default interval. Change the limit on the client:

```elixir
tcp_user_timeout_ms: 10_000
```

If `send_timeout_ms` is above 30 seconds, the default rises to match it. `nil` turns
the check off, and the operating system may then take 15 minutes or more. That is
also what happens on systems other than Linux, where this setting has no effect.

On QUIC, every system notices within about 40 seconds too, but the setting is
[`max_idle_timeout`](transports.md#timeouts).

Neither catches a server program that hangs while its machine keeps running. To
catch that too, on any system, set the `heartbeat` option's `send_interval_ms` on the
server and `receive_timeout_ms` on the client.

## Failure details

Rejected messages, invalid sends from a handler and callback exceptions are
reported as a `NodeWire.Error` with a `stage` and a `code`. Exception messages,
payloads and credentials are left out. The side that failed sees the error; its
peer usually sees only `:transport_closed`.
