defmodule NodeWire.ServerBusyTest do
  use ExUnit.Case
  alias NodeWire.{Client, Server, TestTLS}

  defp reason(client, attempts \\ 2500) do
    case Client.status(client).reason do
      nil when attempts > 0 ->
        Process.sleep(10)
        reason(client, attempts - 1)

      reason ->
        reason
    end
  end

  test "every client that a full server turns away learns why" do
    # A hundred TLS handshakes at once take seconds on a busy core.
    patient = [tls_handshake_timeout_ms: 25_000, handshake: [timeout_ms: 25_000]]
    opts = TestTLS.server_opts(self(), [limits: [max_connections: 1]] ++ patient)
    port = Server.port(start_supervised!({Server, opts}))
    opts = TestTLS.client_opts(self(), port, patient)
    start_supervised!({Client, opts}, id: :first)
    assert_receive {:nodewire, :ready, _, nil}, 10_000

    reasons =
      for n <- 1..100 do
        start_supervised!({Client, opts}, id: n)
      end
      |> Enum.map(&reason/1)

    assert Enum.frequencies(reasons) == %{server_busy: 100}
  end
end
