# Getting started

This guide runs a server and an agent on your machine. The server sends the agent
some text, and the agent sends it back in capitals.

## 1. Create a certificate

NodeWire always encrypts connections, so the server needs a certificate. In an empty
directory, create one for `localhost` with OpenSSL 3:

```sh
openssl req -x509 -newkey rsa:2048 -nodes -days 30 \
  -subj "/CN=NodeWire local CA" -keyout ca.key -out ca.pem

openssl req -x509 -newkey rsa:2048 -nodes -days 30 \
  -subj "/CN=localhost" -CA ca.pem -CAkey ca.key \
  -addext "basicConstraints=critical,CA:FALSE" \
  -addext "subjectAltName=DNS:localhost" \
  -keyout server.key -out server.pem
```

These are for local testing only.

## 2. Write the script

Save this as `demo.exs` in the same directory. The numbered parts are explained
below.

```elixir
Mix.install([{:node_wire, "~> 0.2.0"}])

# 1. The messages both sides share
defmodule MyApp.Wire do
  use NodeWire.Protocol, id: "myapp.agent", version: 1, codec: :json

  message(:job, id: 1)
  message(:result, id: 2)
end

# 2. The server's side of each connection
defmodule MyApp.ServerHandler do
  use NodeWire.Handler

  def init(token), do: {:ok, %{token: token}}

  def authenticate(%{"node" => node, "token" => token}, _conn, state) do
    if :crypto.hash_equals(hash(token), hash(state.token)),
      do: {:ok, node, state},
      else: {:error, :denied, state}
  end

  def authenticate(_credentials, _conn, state), do: {:error, :denied, state}

  def validate_message(:result, %{"text" => text} = result, _conn, _state)
      when is_binary(text),
      do: {:ok, result}

  def validate_message(_, _, _, _), do: {:error, :invalid_message}

  def handle_message({:result, %{"text" => text}}, conn, state) do
    IO.puts("#{conn.identity} replied: #{text}")
    {:noreply, state}
  end

  defp hash(value), do: :crypto.hash(:sha256, value)
end

# 3. The agent's side
defmodule MyApp.AgentHandler do
  use NodeWire.Handler

  def init(credentials), do: {:ok, credentials}
  def handshake_data(_conn, credentials), do: {:ok, credentials, credentials}

  def validate_message(:job, %{"text" => text} = job, _conn, _state) when is_binary(text),
    do: {:ok, job}

  def validate_message(_, _, _, _), do: {:error, :invalid_message}

  def handle_message({:job, %{"text" => text}}, _conn, state),
    do: {:noreply, state, [{:send, {:result, %{"text" => String.upcase(text)}}}]}
end

# 4. Start both
server =
  {NodeWire.Server,
   name: MyApp.AgentServer,
   protocols: [MyApp.Wire],
   handler: MyApp.ServerHandler,
   handler_args: "example-token",
   phases: [
     initial: :ready,
     ready: :ready,
     states: %{ready: %{incoming: [:result], outgoing: [:job], next: []}}
   ],
   transport: {:tls, port: 5000, options: [certfile: "server.pem", keyfile: "server.key"]}}

agent =
  {NodeWire.Client,
   name: MyApp.Agent,
   protocols: [MyApp.Wire],
   handler: MyApp.AgentHandler,
   handler_args: %{"node" => "agent-01", "token" => "example-token"},
   phases: [
     initial: :ready,
     ready: :ready,
     states: %{ready: %{incoming: [:job], outgoing: [:result], next: []}}
   ],
   transport: {:tls, host: "localhost", port: 5000, options: [cacertfile: "ca.pem"]}}

{:ok, supervisor} = Supervisor.start_link([server, agent], strategy: :one_for_one)

# Only needed in a script: IEx would otherwise stop them once this file is loaded.
Process.unlink(supervisor)
```

1. **Protocol:** names each message and gives it a number. See
   [Protocols and validation](protocols.md).
2. **Server handler:** `authenticate/3` checks the agent's credentials and returns
   its identity, here `"agent-01"`. `validate_message/4` checks each payload before
   `handle_message/3` sees it.
3. **Agent handler:** `handshake_data/2` supplies the credentials. `handle_message/3`
   answers each job by returning a `:send` action.
4. **Options:** `phases` lists what each side may send and receive. This example
   needs only one phase; see [Handlers and phases](handlers-and-phases.md#phases) for
   connections that need setup first.

## 3. Send a message

Start the script in IEx:

```sh
iex demo.exs
```

The agent connects in the background, and debug logs show its progress. Send it a job:

```elixir
NodeWire.Server.send(MyApp.AgentServer, "agent-01", {:job, %{"text" => "hello"}})
# => :ok
# agent-01 replied: HELLO
```

If you get `{:error, :not_connected}`, check the agent for a reason:

```elixir
NodeWire.Client.status(MyApp.Agent)
```

## Try it over QUIC

Add `{:quicx, "~> 0.1.3"}` to the list in `Mix.install`, and change `:tls` to `:quic`
in both `transport` options. Everything else stays the same.
[Choosing a transport](transports.md) explains when that is worth doing.

## Moving it into your applications

- Put the protocol in both applications, and each handler in its own.
- Add the server and agent to their applications' supervision trees.
- Keep tokens and keys out of your source code, and give each agent its own token.
  Here, anyone with the shared token can claim any identity.
- Use a certificate that matches the server's real hostname. See [TLS](tls.md).
