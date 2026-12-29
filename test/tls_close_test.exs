defmodule NodeWire.TLSCloseHandler do
  use NodeWire.Handler
  def init(args), do: {:ok, args}
  def handshake_data(_, s), do: {:ok, %{}, s}
  def authenticate(_, _, s), do: {:ok, "node-01", s}
  def validate_message(_, payload, _, _), do: {:ok, payload}

  # Makes the messages take a while to send.
  def validate_outgoing(_, {n, _} = payload, _, _) do
    if n > 1000, do: Process.sleep(5)
    {:ok, payload}
  end

  def handle_message({:job, {n, _}}, conn, s) do
    Process.sleep(10)
    send(s.test, {:got, conn.role, n})
    {:noreply, s}
  end

  def handle_info({:actions, actions}, _, s), do: {:noreply, s, actions}
  def handle_info(:stop, _, s), do: {:stop, :done, s}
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

    %{opts: opts}
  end

  defp server(opts) do
    listen = {:tls, [port: 0, options: TestTLS.server_options()]}
    start_supervised!({Server, TestTLS.server_opts(self(), [transport: listen] ++ opts)})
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

  defp finish(ending, client, server, from) do
    case ending do
      :disconnect -> :ok = Client.disconnect(client)
      :stop_client -> :ok = stop_supervised(Client)
      :stop_server -> :ok = stop_supervised(Server)
      :server_disconnect -> :ok = Server.disconnect(server, "node-01")
      :close_action -> :ok
      stop when stop in [:client_handler, :server_handler] -> :ok = Connection.notify(from, :stop)
    end
  end

  defp sends(ns, size), do: for(n <- ns, do: {:send, {:job, {n, :binary.copy("a", size)}}})

  # Ends a connection right after sending 101..120, while the other side sends `incoming`.
  # Those must arrive if the close ended within its second. A machine that stalls for longer
  # proves nothing, so then this tries again.
  defp assert_delivered(ending, incoming, size, opts, attempts \\ 5) do
    server = server(opts)
    {client, server_conn, client_conn} = client(Server.port(server), opts)

    {from, to} =
      if ending in [:stop_server, :server_disconnect, :server_handler],
        do: {server_conn, client_conn},
        else: {client_conn, server_conn}

    ref = Process.monitor(from.owner)
    :ok = Connection.notify(to, {:actions, sends(incoming, size)})
    close = if ending == :close_action, do: [close: :normal], else: []
    :ok = Connection.notify(from, {:actions, sends(101..120, size) ++ close})
    # Waits until those were written.
    if close == [], do: :ok = Connection.notify(from, {:actions, []}, timeout_ms: 10_000)

    started = System.monotonic_time(:millisecond)
    finish(ending, client, server, from)
    assert_receive {:DOWN, ^ref, :process, _, _}, 5000
    elapsed = System.monotonic_time(:millisecond) - started
    # They are in order, so none follows a missing one.
    missing = Enum.drop_while(101..120, &received?(to.role, &1))

    if missing != [] and elapsed >= 950 and attempts > 1 do
      stop_supervised(Client)
      stop_supervised(Server)
      flush()
      assert_delivered(ending, incoming, size, opts, attempts - 1)
    else
      assert missing == []
    end
  end

  defp received?(role, n) do
    receive do
      {:got, ^role, ^n} -> true
    after
      2000 -> false
    end
  end

  defp flush do
    receive do
      _ -> flush()
    after
      0 -> :ok
    end
  end

  @endings [
    :disconnect,
    :stop_client,
    :close_action,
    :client_handler,
    :stop_server,
    :server_disconnect,
    :server_handler
  ]

  # A TCP socket that closes with unread data resets the connection.
  for ending <- @endings, size <- [2_000, 60_000] do
    @tag ending: ending, size: size
    test(
      "messages of #{size} bytes arrive although the closing side has unread ones: #{ending}",
      %{opts: opts, ending: ending, size: size},
      do: assert_delivered(ending, 1..30, size, opts)
    )
  end

  for ending <- @endings do
    @tag ending: ending
    test(
      "messages arrive although the other side is still sending: #{ending}",
      %{opts: opts, ending: ending},
      do: assert_delivered(ending, 1001..1030, 2_000, opts)
    )
  end

  test "ending waits a bounded time for a peer that hangs", %{opts: opts} do
    server = server(opts)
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
