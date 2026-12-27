defmodule NodeWire.TcpUserTimeoutTest do
  use ExUnit.Case
  alias NodeWire.{Client, Config, Server, TestStallingProxy, TestTLS}

  @linux :os.type() == {:unix, :linux}

  defp build(extra), do: Config.build(TestTLS.client_opts(self(), 1, extra), :client)

  # Peers that stop reading are the only unacknowledged data a test can produce
  # without privileges. The long send timeout leaves only the TCP one to act.
  defp stalled_client(extra) do
    server = start_supervised!({Server, TestTLS.server_opts(self())})
    {proxy, port} = TestStallingProxy.start(Server.port(server))
    opts = [send_timeout_ms: 20_000, heartbeat: [send_interval_ms: 50]] ++ extra
    client = start_supervised!({Client, TestTLS.client_opts(self(), port, opts)})
    assert_receive {:nodewire, :ready, _, nil}, 2000

    TestStallingProxy.stall(proxy, 4000)
    spawn(fn -> Client.send(client, {:resource_sample, String.duplicate("a", 15_000_000)}) end)
    Process.sleep(3000)
    Client.status(client)
  end

  if not @linux, do: @tag(skip: "TCP_USER_TIMEOUT is only set on Linux")

  test "a client drops a connection whose data goes unacknowledged for too long" do
    assert %{state: :disconnected, reason: :transport_closed} =
             stalled_client(tcp_user_timeout_ms: 500)
  end

  test "nil leaves unacknowledged data to the operating system" do
    assert %{state: :negotiated} = stalled_client(tcp_user_timeout_ms: nil)
  end

  test "the default is 30 seconds, or send_timeout_ms if that is longer" do
    assert build([]).tcp_user_timeout == 30_000
    assert build(send_timeout_ms: 40_000).tcp_user_timeout == 40_000
    assert build(send_timeout_ms: 40_000, tcp_user_timeout_ms: 1000).tcp_user_timeout == 1000
    assert build(tcp_user_timeout_ms: nil).tcp_user_timeout == nil
  end

  test "the value must be a positive integer or nil" do
    for bad <- [0, -1, 1.5, :infinity] do
      assert_raise ArgumentError, "invalid timer configuration", fn ->
        build(tcp_user_timeout_ms: bad)
      end
    end
  end
end
