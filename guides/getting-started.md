# Getting started

This guide runs a server and an agent on your machine. The server sends the agent
some text, and the agent answers with it in capitals.

## 1. Write the script

Save this as `demo.exs` in an empty directory. The numbered parts are explained below.

```elixir
Mix.install([{:node_wire, "~> 0.2.3"}])

# 1. The messages both sides share
defmodule MyApp.Wire do
  use NodeWire.Protocol, id: "myapp.agent", version: 1, codec: :json

  message(:job, id: 1, from: :server, reply: :result, validate: &text/1)
  message(:result, id: 2, from: :client, validate: &text/1)

  def text(%{"text" => text} = payload) when is_binary(text), do: {:ok, payload}
  def text(_), do: {:error, :invalid_text}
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

  def handle_message(_message, _conn, state), do: {:noreply, state}

  defp hash(value), do: :crypto.hash(:sha256, value)
end

# 3. The agent's side
defmodule MyApp.AgentHandler do
  use NodeWire.Handler

  def init(credentials), do: {:ok, credentials}
  def handshake_data(_conn, credentials), do: {:ok, credentials, credentials}

  def handle_call({:job, %{"text" => text}}, _from, _conn, state),
    do: {:reply, %{"text" => String.upcase(text)}, state}

  def handle_message(_message, _conn, state), do: {:noreply, state}
end

# 4. A certificate for this machine
unless File.exists?("certs/ca.pem"), do: NodeWire.Certs.generate!("certs")

# 5. Start both
server =
  {NodeWire.Server,
   name: MyApp.AgentServer,
   protocols: [MyApp.Wire],
   handler: MyApp.ServerHandler,
   handler_args: "example-token",
   transport:
     {:tls, port: 5000, options: [certfile: "certs/server.pem", keyfile: "certs/server.key"]}}

agent =
  {NodeWire.Client,
   name: MyApp.Agent,
   protocols: [MyApp.Wire],
   handler: MyApp.AgentHandler,
   handler_args: %{"node" => "agent-01", "token" => "example-token"},
   transport: {:tls, host: "localhost", port: 5000, options: [cacertfile: "certs/ca.pem"]}}

{:ok, supervisor} = Supervisor.start_link([server, agent], strategy: :one_for_one)

# Only needed in a script: IEx would otherwise stop them once this file is loaded.
Process.unlink(supervisor)
```

1. **Protocol:** gives each message a number, and says which side sends it and what
   answers it. `text/1` checks each payload before a handler sees it. See
   [Protocols and validation](protocols.md).
2. **Server handler:** `authenticate/3` checks the agent's credentials and returns
   its identity, here `"agent-01"`. This server gets no messages except answers, so
   `handle_message/3` has nothing to do.
3. **Agent handler:** `handshake_data/2` supplies the credentials. `handle_call/4`
   answers each job.
4. **Certificate:** NodeWire always encrypts connections, so the server needs one. This
   is only for local testing. In a project, `mix node_wire.gen.certs` creates the same files.
5. **Options:** `NodeWire` lists them all.

## 2. Send a job

Start the script in IEx:

```sh
iex demo.exs
```

The agent connects in the background, and debug logs show its progress. Give it a job:

```elixir
NodeWire.Server.call(MyApp.AgentServer, "agent-01", {:job, %{"text" => "hello"}})
# => {:ok, %{"text" => "HELLO"}}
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
