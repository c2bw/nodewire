defmodule NodeWire.ServerBusyTest do
  use ExUnit.Case
  alias NodeWire.{Client, Server, TestTLS}

  defp reason(client, attempts \\ 300) do
    case Client.status(client).reason do
      nil when attempts > 0 ->
        Process.sleep(10)
        reason(client, attempts - 1)

      reason ->
        reason
    end
  end

  test "every client that a full server turns away learns why" do
    server =
      start_supervised!({Server, TestTLS.server_opts(self(), limits: [max_connections: 1])})

    port = Server.port(server)
    opts = TestTLS.client_opts(self(), port)
    start_supervised!({Client, opts}, id: :first)
    assert_receive {:nodewire, :ready, _, nil}, 2000

    reasons =
      for n <- 1..100 do
        start_supervised!({Client, opts}, id: n)
      end
      |> Enum.map(&reason/1)

    assert Enum.frequencies(reasons) == %{server_busy: 100}
  end
end
