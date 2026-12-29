# Choosing a transport

NodeWire runs over TLS or QUIC. Your protocols, handlers and phases are the same on
both; only the `transport` option changes.

**Use TLS unless you have a reason not to.** It needs no extra dependency and gets
through almost any network. It is the better choice when:

- agents are behind firewalls or proxies that only allow TCP
- your messages are small, or all have to arrive in order
- agents run on a platform without a [prebuilt `quicx`](#adding-quic)
- agents still use NodeWire 0.1.x, which only has TLS

**Use QUIC when large transfers share a connection with messages that shouldn't wait
for them.** TLS sends everything in one line, so a large message delays the ones behind
it, including heartbeats. QUIC, which runs over UDP, can send several messages side by
side, and a lost packet only delays the ones it belongs to. For this to help, you must
[say which messages needn't wait](ordering.md). Heartbeats never do.

One server can [accept both](#using-both), and a client can [fall back](#falling-back) to
the other if the server can't be reached. For tests, there is also
[`:local`](testing.md), which needs no network.

## Configuration

On TLS, `options` are those of Erlang's `:ssl`:

```elixir
# Server
transport: {:tls, [port: 5000, options: [certfile: "server.pem", keyfile: "server.key"]]}

# Client
transport: {:tls, [host: "agents.example.com", port: 5000, options: [cacertfile: "ca.pem"]]}
```

On QUIC, they are those of [`quicx`](https://hexdocs.pm/quicx/operations.html). The
common ones have the same names:

```elixir
# Server
transport: {:quic, [port: 5000, options: [certfile: "server.pem", keyfile: "server.key"]]}

# Client
transport: {:quic, [host: "agents.example.com", port: 5000, options: [cacertfile: "ca.pem"]]}
```

QUIC has TLS 1.3 built in, so it uses the same certificates and is as secure.
`conn.transport` tells a handler which one it is on.

## Adding QUIC

1. Add `quicx` beside NodeWire, on the server and on every agent:

   ```elixir
   {:node_wire, "~> 0.3.0"},
   {:quicx, "~> 0.1.3"}
   ```

   It is prebuilt for Linux on x86_64 and ARM64 (glibc 2.36 or later, or musl) and for
   macOS 13 or later on Apple Silicon. Elsewhere, such as on Windows, you must
   [build it from source](https://hexdocs.pm/quicx/readme.html#building-from-source).

2. Open the **UDP** port on the server's firewall. A rule for TCP doesn't cover it, and
   a load balancer in between must forward UDP.

3. Change `:tls` to `:quic` on both sides, and check the
   [options that differ](#options-that-differ).

If nothing answers, for example because UDP is blocked, the client reports
`:connect_failed` after `tls_handshake_timeout_ms` (5 seconds by default) and tries
again later, unless it can [fall back to TLS](#falling-back).

## Options that differ

| | TLS | QUIC |
| --- | --- | --- |
| Accept any server certificate | `verify: :verify_none` | `verify: :none` |
| Without `cacertfile` | Connecting fails | Trusts the system's CAs |
| File names | Strings or charlists | Strings |
| IPv6 server | `:inet6` | `ip: "::"`; on Linux this accepts IPv4 too |
| IPv6 client | `:inet6` | Automatic |
| Require client certificates | `verify: :verify_peer, fail_if_no_peer_cert: true`, with `cacertfile` | `verify_client: :required`, with `cacertfile` |
| Notice a vanished peer | `tcp_user_timeout_ms` | `max_idle_timeout` |
| Use a [renewed certificate](tls.md#renewing-certificates) | `NodeWire.Server.reload_certs/1`, or wait a few minutes | `NodeWire.Server.reload_certs/1` |

[Turning off verification](tls.md#turning-off-verification) is as risky on QUIC as it
is on TLS.

On QUIC, NodeWire sets `:alpn`, `:max_streams`, `:max_uni_streams`, `:max_bidi_streams`,
`:datagrams`, `:early_data`, `:handshake_timeout`, `:max_pending_handshakes` and
`:timeout` itself, and raises if you pass one. Options that only `quicx` can check are
found later: a server fails to start with `:invalid_options`, while a client reports
`:connect_failed` and keeps retrying.

## Timeouts

**`tcp_user_timeout_ms`** doesn't apply to QUIC, and raises. A QUIC connection closes
when nothing has arrived for 30 seconds, on either side and on every operating system.
A lost server is noticed within about 40 seconds, as on TLS. To change this on the
client:

```elixir
options: [cacertfile: "ca.pem", max_idle_timeout: 15_000, keep_alive_interval: 5_000]
```

If the two sides set different values for `max_idle_timeout`, the lower one counts.
Clients send a packet every 10 seconds to keep quiet connections open. Keep
`keep_alive_interval` well below the idle timeout.

**`send_timeout_ms`** means something different on each transport:

- On TLS, it limits each whole message, to 5 seconds by default. Large messages over slow
  links need [a larger value](sending-messages.md#large-messages-on-slow-links).
- On QUIC, it limits how long the connection may go without progress, to 15 seconds by
  default. A message can take much longer than that. A send fails, and closes the
  connection, only when less than 16 KiB of all messages together was accepted in that
  time and no piece was finished. Messages are written in pieces of up to 256 KiB.
  Heartbeats don't count.

### Slow links on QUIC

The receiver lets each group and key go on in steps of an eighth of `stream_window`,
which is 128 KiB by default. Within `send_timeout_ms`, the link must carry one step for
each one being sent. With the defaults, that takes at least:

| Groups and keys being sent at once | Speed |
| --- | --- |
| 1 | 9 KB/s |
| 16 | 140 KB/s |

Leave a margin. If your links are slower or close to this, do one of these:

- Raise `send_timeout_ms` on the side that sends.
- Lower `stream_window` [on both sides](#memory).
- Send fewer files or other keys at once.

`send_timeout_ms` must also be longer than the link's queue takes to drain plus a round
trip, because nothing gets through while a lost packet waits behind that queue. For
example, 8 files at once over 40 KB/s need about 26 seconds, while a 256 KiB queue adds
a pause of 6.5 seconds after a loss. With a margin for both:

```elixir
send_timeout_ms: 45_000
```

A higher value also means that a peer that stops reading is noticed later.

## If one side is ready first

On QUIC, messages with an `order:` wait until the receiver is ready. Until then, only
about 1 MiB (`stream_window`) can be on its way for each [group and
key](ordering.md#many-keys-at-once). If more is sent, and no other message makes progress
for `send_timeout_ms` (15 seconds by default), the connection closes with
`:transport_closed`.

On TLS, messages don't wait. One that the receiver's current phase doesn't allow closes
the connection.

On either, if one side's setup is much slower, wait for a message that says it is ready
before sending it large data.

## Memory

Each QUIC connection can hold more data than a TLS one. These are limits, not
reservations, and a quiet connection stays far below them:

| Data | Default limit | Setting |
| --- | --- | --- |
| Received, but not yet read by NodeWire | 18 MiB | `connection_window` in `options` |
| Incoming messages with an `order:` | 64 MiB | `max_receive_bytes` in `limits` |
| The next incoming message without one | 16 MiB | `max_packet_bytes` in `limits` |
| Queued by `send` and `notify` | 64 MiB | `max_pending_bytes` in `limits` |
| Sent, but not yet confirmed | 18 MiB | `connection_window` in `options` |

The limits count message bytes. Incoming buffers can take about 1.5 times as much
memory. A handler's own sends are [counted separately](sending-messages.md#queue-limits),
up to the same limits, so together with those of `send` they can reach about twice the
amount.

`connection_window` must be at least `(max_lanes + 2) * stream_window`, which is also
its default, so lower one of those two instead, on both sides:

```elixir
# Server
transport: {:quic, [port: 5000, options: [
  certfile: "server.pem", keyfile: "server.key", stream_window: 256 * 1024
]]},
limits: [max_lanes: 8, max_receive_bytes: 16 * 1024 * 1024]

# Client
transport: {:quic, [host: "agents.example.com", port: 5000, options: [
  cacertfile: "ca.pem", stream_window: 256 * 1024
]]},
limits: [max_lanes: 8, max_receive_bytes: 16 * 1024 * 1024]
```

This lowers the first limit to 2.5 MiB and the second to 16 MiB. The cost is speed on
distant links, because each group and key can receive only one `stream_window` per round
trip.

> #### Use the same values on both sides {: .warning}
>
> Give both sides the same `max_lanes` and `stream_window`. The lower `max_lanes` applies
> to both. If the other side's `stream_window` is larger than yours, a few stalled
> transfers can use up all the room you have for sending. Heartbeats are then delayed,
> and the connection may close.

## Exposed servers

> #### Clients can use memory before they log in {: .warning}
>
> While `authenticate/3` runs, a QUIC server may hold up to `connection_window` (18 MiB
> by default) of data for a client it hasn't accepted yet. Many such clients at once
> could use up a server's memory.

If untrusted machines can reach the server:

- Keep `authenticate/3` fast.
- Lower `max_connections` and `max_handshakes` to what you need. Both default to 1,024.
- Lower `stream_window` or `max_lanes` on both sides, as shown above.

The data is never handled, and a client that is refused or takes longer than the
handshake's `timeout_ms` is dropped along with it.

## Using both

Give a server a list to let some agents use TLS and others QUIC, or to move them from one
to the other gradually:

```elixir
files = [certfile: "server.pem", keyfile: "server.key"]

{NodeWire.Server,
 name: MyApp.Server,
 transport: [
   tls: [port: 5000, options: files],
   quic: [port: 5000, options: files]
 ],
 # ...
}
```

Both can have the same port number, because TCP and UDP ports are separate.
`NodeWire.Server.port(server, :quic)` returns the port of one of them.

- **Agents** are found by identity, whichever transport they use, so `NodeWire.Server.send/4`
  works as before. An agent that changes its transport is refused as a
  `:duplicate_identity` until its old connection has ended.
- **Options** outside `transport` apply to both, but defaults that differ, such as that of
  `send_timeout_ms`, still do. `max_connections` is the total for both, and `max_handshakes`
  applies to each.
- **Clients that never log in** count toward `max_connections` until they time out. With the
  defaults, enough of them on one transport can fill the server for both. To always leave
  room for the other, set `max_handshakes` below `max_connections`.
- **If one fails**, for example because its port was taken, agents on the other stay
  connected. The server tries again every 2 seconds and logs a warning. When it starts,
  both must work.
- **When the server stops**, they stop one after the other, so with agents that don't
  respond this can take 1.5 seconds for each.

## Falling back

Some networks block UDP. To let an agent use QUIC where it can and TLS where it can't, give
the client a list as well:

```elixir
{NodeWire.Client,
 transport: [
   quic: [host: "agents.example.com", port: 5000, options: [cacertfile: "ca.pem"]],
   tls: [host: "agents.example.com", port: 5000, options: [cacertfile: "ca.pem"]]
 ],
 # ...
}
```

The client tries them in this order, and goes to the next at once if the server can't be
reached. When all have failed, it waits as usual before it
[tries again](connection-lifecycle.md#reconnecting), starting with the first.

- **Only an unreachable server** causes this. After a refused certificate or login, or a
  connection that is lost later, the next attempt starts with the first transport.
- **Blocked networks cost time** on every new connection, because nothing says that UDP is
  blocked: up to `tls_handshake_timeout_ms`, which applies to each transport. Lower it if 5
  seconds is too long, but leave enough for slow links.
- **An agent on TLS stays there** until its connection ends. `NodeWire.Client.reconnect/1`
  makes it try QUIC again.
- **Someone who can block UDP** can make agents use TLS. That is as secure if its options
  are, so don't turn off verification for one of them.

`conn.transport` shows which one is in use, and the `:transport_fallback`
[event](telemetry.md#lifecycle-events) is emitted each time.

## Other differences

- A server whose port is in use reports it after about 2 seconds, as `:bind`. It keeps
  trying until then, because a port can stay busy briefly after a restart.
- A client whose certificate is refused usually sees `:transport_closed`, not a
  certificate error.
- Clients that stall while connecting, or that `quicx` turns away because of
  `max_handshakes`, emit no `:connection_refused` [event](telemetry.md).
- If both sides close a QUIC connection at the same moment, each may wait the full second
  that it gives the other to receive its last messages.
- After an error, or if a client, server or connection process is killed or crashes, QUIC
  drops messages that are still on their way. On TLS the operating system may still
  deliver them.
- If `quicx` loses a server's socket, the server's processes are restarted, which closes
  its connections. With `port: 0` it then has a new port, so call
  `NodeWire.Server.port/1` again.
