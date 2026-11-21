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
