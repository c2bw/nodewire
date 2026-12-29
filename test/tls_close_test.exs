defmodule NodeWire.TLSCloseHandler do
  use NodeWire.Handler
  def init(args), do: {:ok, args}
  def handshake_data(_, s), do: {:ok, %{}, s}
  def authenticate(_, _, s), do: {:ok, "node-01", s}
  def validate_message(_, payload, _, _), do: {:ok, payload}

  def handle_message({:job, {n, _}}, conn, s) do
    Process.sleep(10)
    send(s.test, {:got, conn.role, n})
    {:noreply, s}
  end

  def handle_info({:actions, actions}, _, s), do: {:noreply, s, actions}
end

defmodule NodeWire.TLSCloseTest do
  use ExUnit.Case
  alias NodeWire.{Client, Connection, OrderedProtocol, Server, TestStallingProxy, TestTLS}

  setup do
    policy = %{incoming: [:job], outgoing: [:job], next: []}

    opts = [
      protocols: [OrderedProtocol],
      handler: NodeWire.TLSCloseHandler,
      handler_args: %{test: self()},
      phases: [initial: :ready, ready: :ready, states: %{ready: policy}]
    ]

    listen = {:tls, [port: 0, options: TestTLS.server_options()]}
    server = start_supervised!({Server, TestTLS.server_opts(self(), [transport: listen] ++ opts)})
    %{server: server, opts: opts}
  end

  defp client(port, opts) do
    connect = {:tls, [host: "localhost", port: port, options: TestTLS.client_options()]}
    opts = TestTLS.client_opts(self(), port, [transport: connect] ++ opts)
    client = start_supervised!({Client, opts})
    assert_receive {:nodewire, :ready, conn, nil}, 2000
    {client, conn, connection(client)}
  end

  defp connection(client) do
    Client.status(client).connection ||
      (
        Process.sleep(5)
        connection(client)
      )
  end

  defp sends(ns, size), do: for(n <- ns, do: {:send, {:job, {n, :binary.copy("a", size)}}})

  # A TCP socket that closes with unread data resets the connection.
  for ending <- [:disconnect, :stop_client, :close_action, :stop_server, :server_disconnect],
      size <- [2_000, 60_000] do
    @tag ending: ending, size: size
    test "messages of #{size} bytes arrive although the closing side has unread ones: #{ending}",
         %{server: server, opts: opts, ending: ending, size: size} do
      {client, server_conn, client_conn} = client(Server.port(server), opts)

      {from, to} =
        if ending in [:stop_server, :server_disconnect],
          do: {server_conn, client_conn},
          else: {client_conn, server_conn}

      :ok = Connection.notify(to, {:actions, sends(1..100, size)})
      close = if ending == :close_action, do: [close: :normal], else: []
      :ok = Connection.notify(from, {:actions, sends(101..120, size) ++ close})
      # Waits until those were written.
      if close == [], do: :ok = Connection.notify(from, {:actions, []}, timeout_ms: 10_000)

      case ending do
        :disconnect -> :ok = Client.disconnect(client)
        :stop_client -> :ok = stop_supervised(Client)
        :stop_server -> :ok = stop_supervised(Server)
        :server_disconnect -> :ok = Server.disconnect(server, "node-01")
        :close_action -> :ok
      end

      role = to.role
      for n <- 101..120, do: assert_receive({:got, ^role, ^n}, 2000)
    end
  end

  test "ending waits a bounded time for a peer that hangs", %{server: server, opts: opts} do
    {proxy, port} = TestStallingProxy.start(Server.port(server))
    {client, _, _} = client(port, opts)
    TestStallingProxy.stall(proxy, 10_000)
    {elapsed, :ok} = :timer.tc(fn -> Client.disconnect(client) end, :millisecond)
    assert elapsed < 2500
    {elapsed, :ok} = :timer.tc(fn -> Server.disconnect(server, "node-01") end, :millisecond)
    assert elapsed < 2500
    assert Server.connections(server) == []
  end
end
