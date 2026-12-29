defmodule NodeWire.RecoveryHandler do
  use NodeWire.Handler
  defdelegate init(args), to: NodeWire.TestHandler

  def handshake_data(_, state),
    do:
      {:ok,
       %{
         "node" => state.identity,
         "token" => Agent.get(state.token_agent, & &1)
       }, state}

  defdelegate validate_message(name, payload, conn, state), to: NodeWire.TestHandler
  defdelegate handle_message(message, conn, state), to: NodeWire.TestHandler
end

defmodule NodeWire.RecoveryTest do
  use ExUnit.Case
  @moduletag :shared
  alias NodeWire.{Client, Server, TestTLS}

  test "successful recovery clears the previous failure and unexpected owner death retries" do
    token = start_supervised!({Agent, fn -> "wrong" end})
    server = start_supervised!({Server, TestTLS.server_opts(self())})

    client =
      start_supervised!(
        {Client,
         TestTLS.client_opts(self(), Server.port(server),
           handler: NodeWire.RecoveryHandler,
           handler_args: %{test: self(), token_agent: token},
           reconnect: [enabled: true, interval_ms: 20]
         )}
      )

    eventually(fn -> Client.status(client).reason == :authentication_failed end)
    Agent.update(token, fn _ -> "secret" end)
    assert :ok = Client.reconnect(client)
    assert_receive {:nodewire, :ready, first, nil}, 2000
    eventually(fn -> match?(%{connection: %{phase: :ready}}, Client.status(client)) end)
    assert Client.status(client).reason == nil

    Process.exit(Client.status(client).connection.owner, :kill)
    assert_receive {:nodewire, :disconnected, %{id: id}, _}, 1000
    assert id == first.id
    assert_receive {:nodewire, :ready, next, nil}, 2000
    refute first.id == next.id
    eventually(fn -> match?(%{connection: %{phase: :ready}}, Client.status(client)) end)
    assert Client.status(client).reason == nil
  end

  test "a duplicate identity rejection retries until the stale connection is released" do
    {_server, incumbent, client} = duplicate_client([])
    eventually(fn -> Client.status(client).reason == :duplicate_identity end)

    Process.exit(incumbent.owner, :kill)
    eventually(fn -> match?(%{connection: %{phase: :ready}}, Client.status(client)) end)
    assert Client.status(client).reason == nil
  end

  test "reconnect policy can make a duplicate identity rejection permanent" do
    {server, incumbent, client} =
      duplicate_client(reconnect_policy: %{duplicate_identity: :permanent})

    eventually(fn -> Client.status(client).reason == :duplicate_identity end)

    Process.exit(incumbent.owner, :kill)
    eventually(fn -> Server.connections(server) == [] end)
    refute_receive {:nodewire, :ready, _, _}, 300
    assert %{state: :disconnected, reason: :duplicate_identity} = Client.status(client)
  end

  # Starts a second client whose identity is already held by a live connection.
  defp duplicate_client(extra) do
    server = start_supervised!({Server, TestTLS.server_opts(self())})
    port = Server.port(server)
    start_supervised!({Client, TestTLS.client_opts(self(), port)}, id: :incumbent)
    assert_receive {:nodewire, :ready, incumbent, nil}, 2000

    opts = [reconnect: [enabled: true, interval_ms: 50]] ++ extra
    client = start_supervised!({Client, TestTLS.client_opts(self(), port, opts)}, id: :duplicate)
    {server, incumbent, client}
  end

  defp eventually(fun, attempts \\ 100)
  defp eventually(fun, 0), do: assert(fun.())

  defp eventually(fun, attempts) do
    if fun.() do
      :ok
    else
      receive do
      after
        10 -> eventually(fun, attempts - 1)
      end
    end
  end
end
