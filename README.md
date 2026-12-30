# NodeWire

[![Hex Version](https://img.shields.io/hexpm/v/node_wire.svg)](https://hex.pm/packages/node_wire)
[![Hex Docs](https://img.shields.io/badge/docs-HexDocs-blue.svg)](https://hexdocs.pm/node_wire/)

**A direct line between your agents and your server.**

NodeWire connects Elixir agents running on other machines to a central server. Each
agent keeps one secure connection open, and either side can send messages over it at
any time.

You write the messages and what to do with them. NodeWire takes care of:

- **Security:** every connection is encrypted, over TLS or QUIC, and your server
  decides who gets in.
- **Staying connected:** heartbeats notice lost agents, and agents reconnect on
  their own.
- **Compatibility:** both sides agree on a protocol version, so you can upgrade them
  separately.
- **Overload:** send queues and message sizes have limits.
- **Visibility:** `:telemetry` events show what each connection is doing.

## What it looks like

Describe the messages in a protocol that both sides share: who sends them, what a valid
one looks like, and what answers them:

```elixir
defmodule MyApp.Wire do
  use NodeWire.Protocol, id: "myapp.agent", version: 1, codec: :json

  message(:job, id: 1, from: :server, reply: :result, validate: &text/1)
  message(:result, id: 2, from: :client, validate: &text/1)

  def text(%{"text" => text} = payload) when is_binary(text), do: {:ok, payload}
  def text(_), do: {:error, :invalid_text}
end
```

Write a handler for each side. This one runs on the agent:

```elixir
defmodule MyApp.AgentHandler do
  use NodeWire.Handler

  def init(credentials), do: {:ok, credentials}
  def handshake_data(_conn, credentials), do: {:ok, credentials, credentials}

  def handle_call({:job, %{"text" => text}}, _from, _conn, state),
    do: {:reply, %{"text" => String.upcase(text)}, state}

  def handle_message(_message, _conn, state), do: {:noreply, state}
end
```

Then give the agent a job from the server, and get its result:

```elixir
NodeWire.Server.call(MyApp.AgentServer, "agent-01", {:job, %{"text" => "hello"}})
# => {:ok, %{"text" => "HELLO"}}
```

**[Getting started](guides/getting-started.md)** has the rest of this example as a
script you can run.

## Installation

NodeWire needs Elixir 1.18+ and Erlang/OTP 27+. Add it to `mix.exs`:

```elixir
def deps do
  [
    {:node_wire, "~> 0.2.3"}
  ]
end
```

That is all TLS needs. [QUIC](guides/transports.md), which can keep large transfers from
holding up other messages, also needs `{:quicx, "~> 0.1.3"}`.

## Good to know

- `send` returning `:ok` means the message left your code, not that the other side
  received it. Use [`call`](guides/sending-messages.md#asking-for-a-reply) to get an answer.
  NodeWire never resends messages.
- Each agent has one connection, and its messages arrive in order unless you
  [say otherwise](guides/ordering.md).
- Both sides must run Elixir, unless you write your own peer for the
  [wire format](guides/protocols.md#wire-format).

## Documentation

- [Getting started](guides/getting-started.md): a working server and agent
- [Protocols and validation](guides/protocols.md): messages, versions and codecs
- [Handlers and phases](guides/handlers-and-phases.md): callbacks and connection setup
- [Sending messages](guides/sending-messages.md): sending, asking, errors and size limits
- [Ordering](guides/ordering.md): letting messages overtake each other
- [Connection lifecycle](guides/connection-lifecycle.md): who is connected, reconnects and heartbeats
- [Choosing a transport](guides/transports.md): TLS or QUIC
- [TLS](guides/tls.md): certificates and authentication
- [Testing](guides/testing.md): your handlers without certificates or ports
- [Telemetry](guides/telemetry.md): events and measurements
- [All options](https://hexdocs.pm/node_wire/NodeWire.html) and their defaults
- [Changelog](CHANGELOG.md) and compatibility policy

## License

MIT. See [LICENSE](LICENSE).
