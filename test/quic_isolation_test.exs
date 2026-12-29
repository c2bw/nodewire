defmodule NodeWire.QuicIsolationHandler do
  use NodeWire.Handler
  def init(args), do: {:ok, args}
  def handshake_data(_, s), do: {:ok, %{}, s}
  def authenticate(_, _, s), do: {:ok, "node-01", s}
  def validate_message(_, payload, _, _), do: {:ok, payload}

  def handle_message({_, {name, data}}, conn, s) do
    send(s.test, {:got, conn.role, name, byte_size(data), System.monotonic_time(:millisecond)})
    {:noreply, s}
  end

  def handle_info({:actions, actions}, _, s), do: {:noreply, s, actions}
end

defmodule NodeWire.QuicIsolationTest do
  use ExUnit.Case
  alias NodeWire.{Client, Connection, OrderedProtocol, Server, TestTLS, TestUdpProxy}

  @names [:job, :chunk, :metric]
  @slow [bytes_per_second: 4_000_000, delay_ms: 10]
  # Far more often than the server gives up, even on a busy machine.
  @heartbeat [send_interval_ms: 200]
  @impatient [receive_timeout_ms: 3_000]

  defp opts(extra) do
    policy = %{incoming: @names, outgoing: @names, next: []}

    Keyword.merge(
      [
        protocols: [OrderedProtocol],
        handler: NodeWire.QuicIsolationHandler,
        handler_args: %{test: self()},
        phases: [initial: :ready, ready: :ready, states: %{ready: policy}],
        heartbeat: []
      ],
      extra
    )
  end

  # Returns the two connections, which cross a slow link unless `link` is :direct.
  defp connect(server_extra, client_extra, options \\ [], link \\ :slow) do
    files = [certfile: "test/fixtures/server.pem", keyfile: "test/fixtures/server.key"]
    transport = {:quic, [port: 0, options: files ++ options]}
    server_opts = TestTLS.server_opts(self(), opts([transport: transport] ++ server_extra))
    server = start_supervised!({Server, server_opts})
    port = Server.port(server)
    port = if link == :slow, do: elem(TestUdpProxy.start(port, @slow), 1), else: port

    options = [cacertfile: "test/fixtures/ca.pem"] ++ options
    transport = {:quic, [host: "localhost", port: port, options: options]}
    client_opts = TestTLS.client_opts(self(), port, opts([transport: transport] ++ client_extra))
    client = start_supervised!({Client, client_opts})
    assert_receive {:nodewire, :connected, conn, nil}, 5_000
    eventually(fn -> Client.status(client).state == :negotiated end)
    {conn, Client.status(client).connection}
  end

  # Only queues the messages, and returns when.
  defp send_all(conn, messages) do
    actions =
      for {type, name, bytes, opts} <- messages,
          do: {:send, {type, {name, :binary.copy("x", bytes)}}, opts}

    started = now()

    with {:error, _} = error <- Connection.notify(conn, {:actions, actions}) do
      assert_receive {:nodewire, :disconnected, _, reason}, 1_000, inspect(error)
      flunk("disconnected: #{inspect(reason)}")
    end

    started
  end

  # When it arrived
  defp await(role, name, timeout) do
    assert_receive {:got, ^role, ^name, bytes, at}, timeout
    {bytes, at}
  end

  defp eventually(fun, attempts \\ 500) do
    unless fun.() do
      if attempts == 0, do: flunk("condition was never met")
      Process.sleep(10)
      eventually(fun, attempts - 1)
    end
  end

  defp now, do: System.monotonic_time(:millisecond)

  test "a large transfer doesn't hold up other messages or heartbeats" do
    {_, client} = connect([heartbeat: @impatient], heartbeat: @heartbeat)
    started = send_all(client, [{:chunk, :large, 16_000_000, []}])

    sent =
      for n <- 1..10 do
        Process.sleep(100)
        {n, send_all(client, [{:job, n, 10, []}])}
      end

    {16_000_000, finished} = await(:server, :large, 30_000)
    # The link can't be faster, so the heartbeats were needed: the server waits 3 s.
    assert finished - started > 3_500

    delays =
      for {n, at} <- sent do
        {10, arrived} = await(:server, n, 0)
        assert arrived < finished
        arrived - at
      end

    assert Enum.max(delays) < 500, "the jobs took #{inspect(delays)} ms"
    refute_received {:nodewire, :disconnected, _, _}
  end

  test "two keys share the link" do
    {_, client} = connect([], [])

    started =
      send_all(client, [
        {:chunk, :a, 4_000_000, [key: "a"]},
        {:chunk, :b, 4_000_000, [key: "b"]},
        {:chunk, :small, 10, [key: "c"]}
      ])

    [small, first, last] =
      Enum.sort(
        for name <- [:small, :a, :b] do
          {_, at} = await(:server, name, 30_000)
          {at - started, name}
        end
      )

    assert {small, :small} = small
    {{first, _}, {last, _}} = {first, last}
    # One after the other, the first would take half as long as both.
    assert first > 0.75 * last
    assert small < 0.5 * first
  end

  test "large messages in both directions at once complete" do
    {server, client} = connect([], [], stream_window: 65_536)
    started = send_all(server, [{:chunk, :down, 8_000_000, []}])
    send_all(client, [{:chunk, :up, 8_000_000, []}])

    {8_000_000, down} = await(:client, :down, 20_000)
    {8_000_000, up} = await(:server, :up, 20_000)
    assert max(down, up) - started < 20_000
  end

  test "heartbeats survive when every lane is stalled" do
    policy = %{incoming: @names, outgoing: [], next: [:ready]}
    ready = %{policy | next: []}
    phases = [initial: :waiting, ready: :ready, states: %{waiting: policy, ready: ready}]

    {server, client} =
      connect(
        [heartbeat: @impatient, phases: phases],
        # The stalled writes must not fail.
        [heartbeat: @heartbeat, send_timeout_ms: 60_000],
        [],
        :direct
      )

    send_all(client, for(n <- 1..16, do: {:chunk, n, 2_000_000, [key: n]}))
    # As much as the windows of 16 lanes hold
    eventually(fn -> received_bytes(server) >= 16 * 1_048_576 end)

    # More than the default lane's window, so its credit must keep coming back, and for
    # longer than the server waits for a heartbeat.
    for n <- 17..36 do
      send_all(client, [{:job, n, 100_000, []}])
      await(:server, n, 5_000)
      Process.sleep(200)
    end

    refute_received {:got, _, _, _, _}
    refute_received {:nodewire, :disconnected, _, _}

    :ok = Connection.notify(server, {:actions, [{:phase, :ready}]})
    for n <- 1..16, do: assert({2_000_000, _} = await(:server, n, 30_000))
  end

  defp received_bytes(conn) do
    {:ok, stats} = Quicx.stats(:sys.get_state(conn.owner).link.quic)
    stats.udp_rx_bytes
  end
end
