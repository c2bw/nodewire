# Handlers and phases

A handler holds your application logic for one connection. Each connection has its
own process and state, and a reconnecting client starts with fresh state.

Servers must implement `init/1`, `authenticate/3` and `handle_message/3`. Clients
need `init/1`, `handshake_data/2` and `handle_message/3`. Both should override
`validate_message/4`, which rejects everything by default. `NodeWire.Handler`
documents every callback and its return values.

## Phases

Phases control which messages are allowed at each point. Use them when a
connection needs setup before it can do real work. Here the server sends
configuration, the agent applies it, and only then can jobs flow.

The server's phases:

```elixir
phases: [
  initial: :setup,
  ready: :ready,
  states: %{
    setup: %{incoming: [:configured], outgoing: [:config], next: [:ready]},
    ready: %{incoming: [:result], outgoing: [:job], next: []}
  }
]
```

The agent mirrors them, with `incoming` and `outgoing` swapped. The server's
handler starts the exchange:

```elixir
def handle_negotiated(_conn, state),
  do: {:noreply, state, [{:send, {:config, %{"workers" => 4}}}]}

def handle_message({:configured, _}, _conn, state),
  do: {:noreply, state, [{:phase, :ready}]}
```

And the agent's handler answers:

```elixir
def handle_message({:config, config}, _conn, state) do
  {:noreply, Map.put(state, :config, config),
   [{:send, {:configured, %{}}}, {:phase, :ready}]}
end
```

- Each side changes its own phase. NodeWire doesn't keep them in step.
- A message that isn't allowed in the current phase closes the connection when it
  arrives, before it is decoded.
- The connection closes if it isn't ready within `readiness_timeout_ms` (35
  seconds by default). Heartbeats don't extend this.

If no setup is needed, use one phase as both `initial` and `ready`.

## Actions

Callbacks can return a list of actions, which run in order:

| Action | Effect |
| --- | --- |
| `{:send, {name, payload}}` | Sends a message |
| `{:send, {name, payload}, tag: tag}` | Sends, then calls `handle_sent/3` with the tag |
| `{:send, {name, payload}, key: key}` | Sends in order with [the same key](ordering.md#keys); combines with `tag` |
| `{:phase, phase}` | Moves to a phase listed in `next` |
| `{:close, reason}` | Closes the connection; must be last |

If an action fails, the connection closes and later actions don't run. Messages
already sent can't be taken back.

`handle_sent/3` runs once its own message is written. On QUIC, that can be after later
actions have run and later messages have been sent.

## Doing slow work

Callbacks run one at a time in the connection's process, so a slow one delays
messages and heartbeats. On TLS, incoming heartbeats also wait behind the messages that
arrived before them. If a handler needs longer than `receive_timeout_ms` (30 seconds by
default on servers) to work through those, the connection closes with
`:heartbeat_timeout`.

Hand long work to another process and report back with `NodeWire.Connection.notify/3`:

```elixir
def handle_message({:job, job}, conn, state) do
  Task.Supervisor.start_child(MyApp.Tasks, fn ->
    NodeWire.Connection.notify(conn, {:finished, MyApp.run(job)})
  end)

  {:noreply, state}
end

def handle_info({:finished, result}, _conn, state),
  do: {:noreply, state, [{:send, {:result, result}}]}
```

`conn` refers to this exact connection. If it has since been replaced, `notify`
returns `{:error, :stale_connection}`, so old results can't leak into a new
connection.

Never call `send` or `notify` for your own connection from inside a callback: the
process would wait for itself. Return a `:send` action instead.
