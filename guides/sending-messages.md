# Sending messages

A client sends to its server. A server sends to an agent by its identity:

```elixir
NodeWire.Client.send(MyApp.AgentClient, {:result, result})
NodeWire.Server.send(MyApp.AgentServer, "agent-01", {:job, job})
```

Inside a handler, return a [`:send` action](handlers-and-phases.md#actions).

## What the result means

`:ok` means the message was handed to the local connection. It does **not** mean the
peer received or processed it. If you need to know, [ask for a reply](#asking-for-a-reply).

Messages sent just before a connection ends get about a second to arrive. An error, a
crash or a killed process can still lose them.
[More on this](transports.md#other-differences).

NodeWire never resends messages, including after a reconnect.

| Error | Meaning | Safe to retry? |
| --- | --- | --- |
| `:not_connected`, `:stale_connection` | No usable connection | Yes, once connected |
| `:not_ready` | Setup hasn't finished | Yes, once ready |
| `:busy` | Too much is already queued | Yes, after a pause |
| `{:message_not_allowed, phase}` | Not allowed in this phase | No |
| `{:invalid_outbound, error}` | Failed validation, encoding or a size limit | No, fix the message |
| `{:outcome_unknown, reason}` | It may or may not have been sent | Only if a duplicate is harmless |

`timeout_ms` (5 seconds by default) limits how long the caller waits for the message to
be written. When it expires you get `{:outcome_unknown, :timeout}`, and the message may
still be sent. Raise it for large messages on slow links.

To update handler state after a write, pass `on_sent: tag`. The connection then
calls `handle_sent/3` before returning `:ok`. Messages sent later may already have
gone out by then.

To let messages overtake each other, give them an [order](ordering.md) and, if you
like, a `key`:

```elixir
NodeWire.Client.send(MyApp.AgentClient, {:chunk, chunk}, key: "file-7")
```

## Asking for a reply

To ask the other side something and wait for the answer, declare which message answers it:

```elixir
message(:job, id: 1, from: :server, reply: :result, validate: &MyApp.Jobs.validate/1)
message(:result, id: 2, from: :client, validate: &MyApp.Jobs.validate_result/1)
```

```elixir
{:ok, result} =
  NodeWire.Server.call(MyApp.AgentServer, "agent-01", {:job, job}, timeout_ms: 30_000)
```

The agent's handler answers in `handle_call/4`:

```elixir
def handle_call({:job, job}, _from, _conn, state),
  do: {:reply, MyApp.run(job), state}
```

`NodeWire.Client.call/3` does the same in the other direction. Many calls can be open at once,
and answers can come in any order.

If the work takes a while, let another process do it. The connection is then free for other
messages and heartbeats:

```elixir
def handle_call({:job, job}, from, _conn, state) do
  Task.Supervisor.start_child(MyApp.Tasks, fn ->
    NodeWire.Connection.reply(from, MyApp.run(job))
  end)

  {:noreply, state}
end
```

`timeout_ms` (5 seconds by default) covers the whole exchange. The errors are those above,
and:

- `{:outcome_unknown, reason}` means no answer came: `:timeout`, or `:connection_lost`. The
  other side may still have done the work, and nothing tells it that you stopped waiting.
- `:not_supported` means the other side can't answer. Its handler has no `handle_call/4`, its
  protocol has no `reply:` for this message, or it runs NodeWire before 0.2.3. For those, keep
  using `send`.
- `:busy` also means that 1,024 calls are already waiting on this connection. Change this
  with `limits: [max_calls: ...]`.

A failure in the work itself is an answer like any other, so put it in the payload.

A handler must not call the other side of its own connection. Send a message instead, or let
another process call.

## Sending to many agents

```elixir
NodeWire.Server.broadcast(MyApp.AgentServer, {:reload, %{}})
# => %{"agent-01" => :ok, "agent-02" => {:error, :busy}}
```

This sends to all connected agents at the same time, so a slow one doesn't hold up the others,
and returns when all have a result. Choose some of them with a list or a function:

```elixir
NodeWire.Server.broadcast(MyApp.AgentServer, message, to: ["agent-01", "agent-02"])
NodeWire.Server.broadcast(MyApp.AgentServer, message, to: &(&1.metadata[:region] == :eu))
```

The function gets each `NodeWire.Conn`, which can hold
[your own data](connection-lifecycle.md#your-own-data).

## Queue limits

Each connection accepts a limited number of pending requests. Beyond either limit,
`send` and `notify` return `{:error, :busy}`:

| | Requests | Size |
| --- | --- | --- |
| TLS | 256 | 16 MiB |
| QUIC, in total | 1,024 | 64 MiB |
| QUIC, for each [group and key](ordering.md) | 256 | 16 MiB |

The last row keeps one stalled transfer from using up the whole allowance. Messages
without an `order:` count as one group, and so do `:none` messages. Notifications only
count toward the total, until their `handle_info/3` callback finishes.

Messages sent by a handler's actions are counted separately, so together the two can
reach about twice these amounts. They never get `:busy`. On QUIC, the action that goes
over a limit waits until enough has been written, and the connection handles nothing
else meanwhile. On TLS, every action waits until its message is written.

While a handler waits:

- Its connection sends no heartbeats. If that lasts longer than the other side's
  `receive_timeout_ms` (30 seconds by default on servers), the other side may close the
  connection with `:heartbeat_timeout`.
- It reads nothing. If the handlers on both sides wait at once, neither gets anywhere,
  and the connection closes after `send_timeout_ms`.
- If the connection is lost, messages it has received but not yet handled are dropped.

So on slow links, don't return large replies as actions. Send them from another process
with `NodeWire.Client.send/3` or `NodeWire.Server.send/4`, which on QUIC leaves the
connection free. On TLS any large write blocks it, whoever sends it, so
[more care is needed](#large-messages-on-slow-links).

[All options](https://hexdocs.pm/node_wire/NodeWire.html#module-limits) lists the settings.

## Message size

Messages can be up to 16 MiB, including an 8-byte header. To allow more, raise the
limit on **both** endpoints:

```elixir
limits: [max_packet_bytes: 64 * 1024 * 1024]
```

This also raises the default queue limits to match. If you set `max_pending_bytes`
yourself, keep it above your largest message; anything bigger always gets `:busy`.

The sender only knows its own limit. If the receiver's is lower, `send` returns
`:ok` and the receiver then closes the connection.

JSON messages also have [nesting and collection limits](protocols.md#choosing-a-codec).

## Large messages on slow links

On TLS, everything on a connection is sent in order, so a large message holds up the
heartbeats behind it. On a slow link this can close a working connection and lose
the message, even after `send` returned `:ok`. `send_timeout_ms` also limits each whole
message there, so it must be longer than your largest message takes.

**Splitting data into smaller messages is the best fix.** [QUIC](transports.md) also
avoids the problem: heartbeats don't wait for messages, and neither do messages with
another [order](ordering.md), though very slow links have
[limits of their own](transports.md#slow-links-on-quic). To send large messages over TLS
anyway, estimate how long your largest message takes on
your slowest link and raise two timeouts:

| Setting | Where | Set it above |
| --- | --- | --- |
| `send_timeout_ms` (default 5,000) | Sender | The transfer time |
| `heartbeat: [receive_timeout_ms: ...]` (server default 30,000) | Receiver | The transfer time plus the sender's heartbeat interval |

For example, 16 MiB at 5 Mbit/s takes about 27 seconds:

```elixir
# Client, sending
send_timeout_ms: 40_000

# Server, receiving
heartbeat: [receive_timeout_ms: 60_000]
```

If several large messages can queue up, count them all. Longer timeouts also mean
it takes longer to [notice a dead connection](connection-lifecycle.md#heartbeats).
