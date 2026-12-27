# NodeWire

[![Hex Version](https://img.shields.io/hexpm/v/node_wire.svg)](https://hex.pm/packages/node_wire)
[![Hex Docs](https://img.shields.io/badge/docs-HexDocs-blue.svg)](https://hexdocs.pm/node_wire/)

**A direct line between your agents and your server.**

NodeWire gives Elixir agents a persistent, authenticated connection to their
server. You define the messages, authenticate the peers and decide when each
connection is ready for work. NodeWire handles TLS, protocol negotiation,
heartbeats, bounded send queues and reconnects, with `:telemetry` events to show
you what's happening along the way.

Both endpoints use locally compiled `NodeWire.Protocol` modules. Your application
supplies the authentication, message validation and handlers.

## Installation

NodeWire needs Elixir 1.18+ and Erlang/OTP 27+. Add it to `mix.exs`:

```elixir
def deps do
  [
    {:node_wire, "~> 0.1.2"}
  ]
end
```

## Quickstart

This builds an agent that sends a message to a server and prints the echo.

### 1. Create a local certificate

Connections always use TLS. If you don't have a certificate for `localhost`,
create a test CA and a server certificate with OpenSSL 3:

```sh
mkdir -p tmp/nodewire && cd tmp/nodewire

openssl req -x509 -newkey rsa:2048 -nodes -days 30 \
  -subj "/CN=NodeWire local CA" -keyout ca.key -out ca.pem

openssl req -x509 -newkey rsa:2048 -nodes -days 30 \
  -subj "/CN=localhost" -CA ca.pem -CAkey ca.key \
  -addext "basicConstraints=critical,CA:FALSE" \
  -addext "subjectAltName=DNS:localhost" \
  -keyout server.key -out server.pem

cd ../..
```

Use these only for local development, and keep `tmp/` out of version control.

### 2. Define a protocol and handlers

Place these modules under your application's `lib/` directory:

```elixir
defmodule MyApp.Wire do
  use NodeWire.Protocol,
    id: "myapp.agent",
    version: 1,
    codec: :erlang_term,
    capabilities: ["echo.v1"]

  message(:echo, id: 1)
end
```

Then add a handler for each side. The server checks a token and echoes messages
back; the client prints what it receives:

```elixir
defmodule MyApp.ServerHandler do
  use NodeWire.Handler
  def init(expected_token), do: {:ok, expected_token}
  # Replace this example with your application's constant-time credential check.
  def authenticate(%{"node" => node, "token" => token}, _conn, token),
    do: {:ok, node, nil}

  def authenticate(_, _, state), do: {:error, :denied, state}
  def validate_message(:echo, p, _, _) when is_binary(p), do: {:ok, p}
  def validate_message(_, _, _, _), do: {:error, :invalid_echo}

  def handle_message({:echo, p}, _, state),
    do: {:noreply, state, [{:send, {:echo, p}}]}
end

defmodule MyApp.ClientHandler do
  use NodeWire.Handler
  def init(credentials), do: {:ok, credentials}
  def handshake_data(_, credentials), do: {:ok, credentials, nil}
  def validate_message(:echo, p, _, _) when is_binary(p), do: {:ok, p}
  def validate_message(_, _, _, _), do: {:error, :invalid_echo}

  def handle_message({:echo, p}, _, state) do
    IO.puts(p)
    {:noreply, state}
  end
end
```

### 3. Start both endpoints

Add both endpoints to `MyApp.Application.start/2`. This example has no setup
step, so connections start in the `:ready` phase:

```elixir
phases = [
  initial: :ready,
  ready: :ready,
  states: %{ready: %{incoming: [:echo], outgoing: [:echo], next: []}}
]

server =
  {NodeWire.Server,
   name: MyApp.AgentServer,
   protocols: [MyApp.Wire],
   handler: MyApp.ServerHandler,
   handler_args: "example-token",
   phases: phases,
   transport:
     {:tls,
      [
        port: 5000,
        options: [certfile: ~c"tmp/nodewire/server.pem", keyfile: ~c"tmp/nodewire/server.key"]
      ]}}

client =
  {NodeWire.Client,
   name: MyApp.AgentClient,
   protocols: [MyApp.Wire],
   handler: MyApp.ClientHandler,
   handler_args: %{"node" => "agent-01", "token" => "example-token"},
   phases: phases,
   transport:
     {:tls, [host: "localhost", port: 5000, options: [cacertfile: ~c"tmp/nodewire/ca.pem"]]}}

Supervisor.start_link([server, client], strategy: :one_for_one, name: MyApp.Supervisor)
```

### 4. Send a message

Run `iex -S mix`. Connecting happens in the background, so check the status first:

```elixir
NodeWire.Client.status(MyApp.AgentClient)
# => %{state: :negotiated, ...}

NodeWire.Client.send(MyApp.AgentClient, {:echo, "hello"})
# => :ok, and the client prints "hello"
```

Sending too early returns `{:error, :not_connected}` or `{:error, :not_ready}`.
`:ok` means the message was handed to the local TLS connection, not that the
server received it; see [Sending messages](guides/sending-messages.md).

## Learn more

| Guide | What it covers |
| --- | --- |
| [Protocols and validation](guides/protocols.md) | Versions, codecs, capabilities and checking payloads |
| [Handlers and phases](guides/handlers-and-phases.md) | Callbacks, actions and setup before a connection is ready |
| [Sending messages](guides/sending-messages.md) | Delivery guarantees, errors, size limits and slow links |
| [Connection lifecycle](guides/connection-lifecycle.md) | Reconnects, heartbeats, identities and failure reasons |
| [TLS](guides/tls.md) | Certificates and verification |
| [Telemetry](guides/telemetry.md) | Events, measurements and metadata |

Every option and default is listed in the
[`NodeWire` module docs](https://hexdocs.pm/node_wire/NodeWire.html). Release
history and the compatibility policy are in the [changelog](CHANGELOG.md).

## Contributing

```sh
mix deps.get
mix format --check-formatted
mix compile --warnings-as-errors
mix test
mix docs --warnings-as-errors
```

## License

NodeWire is released under the MIT License. See [LICENSE](LICENSE).
