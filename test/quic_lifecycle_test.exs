defmodule NodeWire.QuicLifecycleHandler do
  use NodeWire.Handler
  def init(args), do: {:ok, args}
  def authenticate(%{"token" => "secret"} = c, _, s), do: {:ok, c["identity"] || "node-01", s}
  def authenticate(_, _, s), do: {:error, :denied, s}

  def handshake_data(_, s) do
    credentials = %{"token" => Map.get(s, :token, "secret")}

    {:ok, if(s[:identity], do: Map.put(credentials, "identity", s.identity), else: credentials),
     s}
  end

  def validate_message(_, payload, _, _), do: {:ok, payload}

  def handle_message(message, conn, s) do
    if s[:slow_ms], do: Process.sleep(s.slow_ms)
    send(s.test, {:got, conn.role, message})
    {:noreply, s}
  end

  def handle_info({:actions, actions}, _, s), do: {:noreply, s, actions}
  def handle_info(:stop, _, s), do: {:stop, :done, s}
  def handle_info(:crash, _, _), do: raise("crash")
  def handle_info(:invalid, _, _), do: :invalid

  def handle_sent(:stop, _, s), do: {:stop, :done, s}

  def handle_disconnect(reason, conn, s) do
    send(s.test, {:handled_disconnect, conn.role, reason})
    :ok
  end
end

defmodule NodeWire.QuicLifecycleTest do
  use ExUnit.Case
  alias NodeWire.{Client, Connection, Control, Negotiation, OrderedProtocol, Server}
  alias NodeWire.{TestTLS, TestUdpProxy, Wire}
  alias NodeWire.Transport.QUIC.Record

  @names [:job, :chunk, :metric]
  @ca "test/fixtures/ca.pem"
  @server_files [certfile: "test/fixtures/server.pem", keyfile: "test/fixtures/server.key"]

  defp opts(extra) do
    policy = %{incoming: @names, outgoing: @names, next: []}

    Keyword.merge(
      [
        protocols: [OrderedProtocol],
        handler: NodeWire.QuicLifecycleHandler,
        handler_args: %{test: self()},
        phases: [initial: :ready, ready: :ready, states: %{ready: policy}]
      ],
      extra
    )
  end

  defp server(extra \\ [], port \\ 0, options \\ []) do
    transport = {:quic, [port: port, options: @server_files ++ options]}
    opts = TestTLS.server_opts(self(), opts([transport: transport] ++ extra))
    start_supervised!({Server, opts})
  end

  defp client(port, extra \\ [], options \\ []) do
    transport = {:quic, [host: "localhost", port: port, options: [cacertfile: @ca] ++ options]}
    opts = TestTLS.client_opts(self(), port, opts([transport: transport] ++ extra))
    start_supervised!({Client, opts}, id: make_ref())
  end

  defp attach(events) do
    test = self()
    id = {__MODULE__, make_ref()}

    :telemetry.attach_many(
      id,
      Enum.map(events, &[:node_wire, &1]),
      fn [_, event], _, metadata, _ -> send(test, {event, metadata.role, metadata.reason}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(id) end)
  end

  defp eventually(fun, attempts \\ 200) do
    unless fun.() do
      if attempts == 0, do: flunk("condition was never met")
      Process.sleep(10)
      eventually(fun, attempts - 1)
    end
  end

  defp ms(fun), do: :timer.tc(fun, :millisecond)

  test "blocked UDP is reported and retried" do
    attach([:reconnect_scheduled])
    {proxy, port} = TestUdpProxy.start(Server.port(server()))
    TestUdpProxy.block(proxy)

    client(port,
      tls_handshake_timeout_ms: 400,
      reconnect: [enabled: true, initial_interval_ms: 20, interval_ms: 20]
    )

    assert_receive {:reconnect_scheduled, :client, :connect_failed}, 900
    assert_receive {:reconnect_scheduled, :client, :connect_failed}, 1000
  end

  test "blocked UDP shows in the client's status" do
    {proxy, port} = TestUdpProxy.start(Server.port(server()))
    TestUdpProxy.block(proxy)
    client = client(port, tls_handshake_timeout_ms: 400)

    {elapsed, _} = ms(fn -> eventually(fn -> Client.status(client).reason != nil end) end)
    assert Client.status(client).reason == :connect_failed
    assert elapsed in 300..900
  end

  test "a client returns after the server restarts on the same port" do
    port = Server.port(server())
    client(port, reconnect: [enabled: true, initial_interval_ms: 20, interval_ms: 100])
    assert_receive {:nodewire, :ready, first, nil}, 2000

    stop_supervised!(Server)
    server([], port)
    assert_receive {:nodewire, :ready, second, nil}, 3000
    refute first.id == second.id
  end

  test "a full server answers server_busy" do
    attach([:connection_refused])
    port = Server.port(server(limits: [max_connections: 1]))
    client(port)
    assert_receive {:nodewire, :ready, _, nil}, 2000

    second = client(port)
    eventually(fn -> Client.status(second).reason != nil end)
    assert Client.status(second).reason == :server_busy
    assert_receive {:connection_refused, :server, :max_connections}
  end

  test "a refused client learns why" do
    {_, port} = TestUdpProxy.start(Server.port(server()), delay_ms: 50)
    client = client(port, handler_args: %{test: self(), token: "wrong"})
    eventually(fn -> Client.status(client).reason != nil end)
    assert Client.status(client).reason == :authentication_failed
  end

  # What was sent must arrive before the connection ends, as on TLS.
  for transport <- [:quic, :tls], stop <- [:client_handler, :server_handler, :handle_sent] do
    @tag transport: transport, stop: stop
    test "messages sent before a stop arrive on #{transport}: #{stop}",
         %{transport: transport, stop: stop} do
      {server, client, conn} = delayed(transport)
      from = if stop == :server_handler, do: :server, else: :client

      send = fn message, opts ->
        if from == :server,
          do: Server.send(server, "node-01", message, opts),
          else: Client.send(client, message, opts)
      end

      large = :binary.copy("a", 200_000)
      for n <- 1..10, do: assert(send.({:job, {n, large}}, []) == :ok)
      for n <- 1..10, do: assert(send.({:chunk, {n, large}}, key: rem(n, 3)) == :ok)
      for n <- 1..10, do: assert(send.({:metric, n}, []) == :ok)

      case stop do
        :handle_sent ->
          assert {:error, _} = send.({:job, {11, large}}, on_sent: :stop)

        _ ->
          :ok = Connection.notify(if(from == :server, do: conn, else: client_conn(client)), :stop)
      end

      peer = if from == :server, do: :client, else: :server
      assert_receive {:handled_disconnect, ^peer, reason}, 3000
      # No CLOSE was sent.
      assert reason == :transport_closed

      got = received(peer)
      jobs = if stop == :handle_sent, do: 11, else: 10
      assert for({:job, {n, _}} <- got, do: n) == Enum.to_list(1..jobs)
      chunks = for {:chunk, {n, _}} <- got, do: n
      assert Enum.sort(chunks) == Enum.to_list(1..10)
      for {_, ns} <- Enum.group_by(chunks, &rem(&1, 3)), do: assert(ns == Enum.sort(ns))
      assert Enum.sort(for {:metric, n} <- got, do: n) == Enum.to_list(1..10)
    end
  end

  # The old connection must be gone before the new one asks for the same identity.
  @one_try %{duplicate_identity: :permanent}

  test "a client that its supervisor restarts comes back online" do
    {_, client, conn} = delayed(:quic, reconnect_policy: @one_try)
    assert Client.send(client, {:job, 1}) == :ok
    assert_receive {:got, :server, {:job, 1}}, 1000

    {:ok, supervisor} = ExUnit.fetch_test_supervisor()
    :ok = Supervisor.terminate_child(supervisor, Client)
    {:ok, client} = Supervisor.restart_child(supervisor, Client)

    assert_receive {:nodewire, :ready, %{id: id}, nil}, 2000
    refute id == conn.id
    eventually(fn -> client_conn(client) end)
    assert Client.send(client, {:job, 2}) == :ok
  end

  test "a client whose handler stops comes back online" do
    reconnect = [enabled: true, initial_interval_ms: 1, interval_ms: 1]
    {_, client, conn} = delayed(:quic, reconnect_policy: @one_try, reconnect: reconnect)
    large = :binary.copy("a", 200_000)
    for n <- 1..10, do: assert(Client.send(client, {:chunk, large}, key: n) == :ok)
    :ok = Connection.notify(client_conn(client), :stop)

    assert_receive {:nodewire, :ready, %{id: id}, nil}, 3000
    refute id == conn.id
    # The old connection delivered everything first.
    assert length(received(:server)) == 10
  end

  # Ends that don't come from a handler
  for {name, from} <- [
        disconnect: :client,
        reconnect: :client,
        stop_client: :client,
        exit_client: :client,
        stop_server: :server
      ],
      transport <- [:quic, :tls] do
    @tag ending: name, from: from, transport: transport
    test "messages sent before the end arrive on #{transport}: #{name}",
         %{ending: ending, from: from, transport: transport} do
      # On TLS, the server may still be reading from the old connection.
      policy = if transport == :quic, do: @one_try, else: %{}
      reconnect = [enabled: true, initial_interval_ms: 50, interval_ms: 50]
      {server, client, _} = delayed(transport, reconnect_policy: policy, reconnect: reconnect)
      large = :binary.copy("a", 200_000)

      send = fn message, opts ->
        if from == :server,
          do: Server.send(server, "node-01", message, opts),
          else: Client.send(client, message, opts)
      end

      for n <- 1..10, do: assert(send.({:job, {n, large}}, []) == :ok)
      for n <- 1..10, do: assert(send.({:chunk, {n, large}}, key: rem(n, 3)) == :ok)

      {elapsed, _} =
        ms(fn ->
          case ending do
            :disconnect -> :ok = Client.disconnect(client)
            :reconnect -> :ok = Client.reconnect(client)
            :stop_client -> :ok = stop_supervised(Client)
            :exit_client -> :ok = GenServer.stop(client, :shutdown)
            :stop_server -> :ok = stop_supervised(Server)
          end
        end)

      assert elapsed < 2000
      peer = if from == :server, do: :client, else: :server

      for n <- 1..10 do
        assert_receive {:got, ^peer, {:job, {^n, _}}}, 2000
        assert_receive {:got, ^peer, {:chunk, {^n, _}}}, 2000
      end

      # The new connection wasn't refused because of the old one.
      if ending == :reconnect, do: assert_receive({:nodewire, :ready, _, nil}, 2000)
    end
  end

  test "ending waits at most about a second for a peer that is gone" do
    for ending <- [:disconnect, :stop_client, :stop_server] do
      server = server()
      {proxy, port} = TestUdpProxy.start(Server.port(server))
      client = client(port)
      assert_receive {:nodewire, :ready, _, nil}, 2000
      eventually(fn -> client_conn(client) end)
      :ok = TestUdpProxy.block(proxy)
      :ok = Server.send(server, "node-01", {:job, 1})
      :ok = Client.send(client, {:job, 1})

      {elapsed, _} =
        ms(fn ->
          case ending do
            :disconnect -> Client.disconnect(client)
            :stop_client -> GenServer.stop(client, :shutdown)
            :stop_server -> stop_supervised!(Server)
          end
        end)

      assert elapsed in 900..2000
      if Process.alive?(client), do: Process.exit(client, :kill)
      if ending != :stop_server, do: stop_supervised!(Server)
    end
  end

  test "a server that stops delivers to every client, and logs nothing" do
    server = server()
    port = Server.port(server)
    large = :binary.copy("a", 200_000)

    log =
      ExUnit.CaptureLog.capture_log(fn ->
        for n <- 1..20 do
          client(port, handler_args: %{test: self(), token: "secret", identity: "node-#{n}"})
        end

        eventually(fn -> length(Server.connections(server)) == 20 end)
        eventually(fn -> Enum.all?(Server.connections(server), &(&1.phase == :ready)) end)

        for n <- 1..20,
            k <- 1..5,
            do: :ok = Server.send(server, "node-#{n}", {:chunk, large}, key: k)

        {elapsed, :ok} = ms(fn -> stop_supervised(Server) end)
        assert elapsed < 1500
        for _ <- 1..100, do: assert_receive({:got, :client, {:chunk, _}}, 2000)
      end)

    assert log == ""
  end

  test "a server can stop right after starting" do
    for _ <- 1..20 do
      server()
      {elapsed, _} = ms(fn -> stop_supervised!(Server) end)
      assert elapsed < 1000
    end
  end

  test "a client still ends with the process that started it" do
    port = Server.port(server())
    transport = {:quic, [host: "localhost", port: port, options: [cacertfile: @ca]]}
    opts = TestTLS.client_opts(self(), port, opts(transport: transport))
    test = self()

    starter =
      spawn(fn ->
        {:ok, client} = Client.start_link(opts)
        send(test, {:client, client})
        Process.sleep(:infinity)
      end)

    assert_receive {:client, client}
    assert_receive {:nodewire, :ready, _, nil}, 2000
    ref = Process.monitor(client)
    Process.exit(starter, :shutdown)
    assert_receive {:DOWN, ^ref, :process, _, :shutdown}, 2000
    assert_receive {:nodewire, :disconnected, _, _}, 2000
  end

  test "a busy handler doesn't hold up a disconnect" do
    {server, client, _} = delayed(:quic, handler_args: %{test: self(), slow_ms: 4000})
    :ok = Server.send(server, "node-01", {:job, 1})
    Process.sleep(200)
    session = client_conn(client).owner
    {elapsed, :ok} = ms(fn -> Client.disconnect(client) end)
    assert elapsed < 2000
    refute Process.alive?(session)
  end

  test "disconnecting leaves no processes behind" do
    {_, client, _} = delayed(:quic)
    %{owner: owner, admission: admission} = client_conn(client)
    :ok = Client.disconnect(client)
    refute Process.alive?(owner)
    eventually(fn -> not (is_pid(admission) and Process.alive?(admission)) end)
    # A disconnect doesn't run the callback, on either transport.
    refute_received {:handled_disconnect, :client, _}
    assert %{state: :disconnected, connection: nil} = Client.status(client)
  end

  test "stopping without having sent anything isn't an error for the peer" do
    {_, _, conn} = delayed(:quic)
    :ok = Connection.notify(conn, :stop)
    assert_receive {:handled_disconnect, :client, :transport_closed}, 1000
  end

  test "a stop waits at most a second for a peer that is gone, and an error not at all" do
    for {message, reason, range} <- [
          {:stop, :application_rejected, 900..2000},
          {:crash, :handle_info, 0..800},
          {:invalid, :invalid_callback, 0..800}
        ] do
      server = server()
      {proxy, port} = TestUdpProxy.start(Server.port(server))
      client = client(port)
      assert_receive {:nodewire, :ready, conn, nil}, 2000
      :ok = TestUdpProxy.block(proxy)
      :ok = Server.send(server, "node-01", {:job, 1})

      {elapsed, _} =
        ms(fn ->
          :ok = Connection.notify(conn, message)
          assert_receive {:handled_disconnect, :server, got}, 3000
          assert if(is_atom(got), do: got, else: got.code) == reason
        end)

      assert elapsed in range
      # The identity was free before the wait.
      assert_received {:nodewire, :disconnected, _, _}
      Process.exit(client, :kill)
      stop_supervised!(Server)
    end
  end

  # Both ends, 25 ms apart on QUIC: {server, client, server's connection}.
  defp delayed(transport, extra \\ []) do
    {options, client_options} =
      if transport == :quic,
        do: {@server_files, [cacertfile: @ca]},
        else: {TestTLS.server_options(), TestTLS.client_options()}

    listen = {transport, [port: 0, options: options]}
    opts = TestTLS.server_opts(self(), opts(transport: listen))
    server = start_supervised!({Server, opts})
    port = Server.port(server)
    port = if transport == :quic, do: elem(TestUdpProxy.start(port, delay_ms: 25), 1), else: port

    connect = {transport, [host: "localhost", port: port, options: client_options]}
    opts = TestTLS.client_opts(self(), port, opts([transport: connect] ++ extra))
    client = start_supervised!({Client, opts})
    assert_receive {:nodewire, :ready, conn, nil}, 2000
    eventually(fn -> client_conn(client) end)
    {server, client, conn}
  end

  defp client_conn(client), do: Client.status(client).connection

  # In the order in which they were handled
  defp received(role) do
    receive do
      {:got, ^role, message} -> [message | received(role)]
    after
      0 -> []
    end
  end

  test "messages that have arrived are handled after the peer has gone" do
    server = server()
    client = client(Server.port(server), handler_args: %{test: self(), slow_ms: 100})
    assert_receive {:nodewire, :ready, conn, nil}, 2000

    # Handling these takes longer than the server waits.
    sends = for n <- 1..20, do: {:send, {:job, n}}
    :ok = Connection.notify(conn, {:actions, sends ++ [{:close, :normal}]})
    assert_receive {:nodewire, :disconnected, _, :normal}, 1000

    # A send that can't be written any more is still answered.
    Process.sleep(1300)
    late = Task.async(fn -> Client.send(client, {:job, :late}) end)

    for n <- 1..20, do: assert_receive({:got, :client, {:job, ^n}}, 1000)
    eventually(fn -> Client.status(client).reason != nil end)
    assert Client.status(client).reason == :normal
    assert {:error, _} = Task.await(late, 1000)
  end

  test "messages sent before a graceful close arrive" do
    server = server()
    client = client(Server.port(server))
    assert_receive {:nodewire, :ready, conn, nil}, 2000

    sends = for n <- 1..20, do: {:send, {:chunk, n}, key: rem(n, 3)}
    :ok = Connection.notify(conn, {:actions, sends ++ [{:close, :normal}]})

    got =
      for _ <- 1..20 do
        assert_receive {:got, :client, {:chunk, n}}, 2000
        n
      end

    assert Enum.sort(got) == Enum.to_list(1..20)
    for {_, ns} <- Enum.group_by(got, &rem(&1, 3)), do: assert(ns == Enum.sort(ns))
    eventually(fn -> Client.status(client).reason != nil end)
    assert Client.status(client).reason == :normal
  end

  test "a handler that sends more than a lane may hold waits for it" do
    limits = [max_lanes: 2, max_lane_pending_messages: 5]
    {_, port} = TestUdpProxy.start(Server.port(server(limits: limits)), delay_ms: 5)
    client(port, limits: limits)
    assert_receive {:nodewire, :ready, conn, nil}, 2000

    # More keys than lanes, so sends also wait for each other's lanes.
    sends =
      for n <- 1..300, do: {:send, {:chunk, {rem(div(n, 10), 3), n}}, key: rem(div(n, 10), 3)}

    :ok = Connection.notify(conn, {:actions, sends})

    got =
      for _ <- 1..300 do
        assert_receive {:got, :client, {:chunk, chunk}}, 5000
        chunk
      end

    for {_, chunks} <- Enum.group_by(got, &elem(&1, 0)), do: assert(chunks == Enum.sort(chunks))
    refute_received {:nodewire, :disconnected, _, _}
  end

  test "a graceful close is bounded" do
    server = server()
    {proxy, port} = TestUdpProxy.start(Server.port(server))
    client(port)
    assert_receive {:nodewire, :ready, _, nil}, 2000
    TestUdpProxy.block(proxy)

    closing = Task.async(fn -> ms(fn -> Server.disconnect(server, "node-01", :normal) end) end)
    assert_receive {:nodewire, :disconnected, _, :normal}, 500

    # Another client takes the identity while the first connection still waits.
    client(Server.port(server))
    assert_receive {:nodewire, :ready, _, nil}, 900
    assert Task.yield(closing, 0) == nil

    assert {elapsed, :ok} = Task.await(closing)
    assert elapsed in 900..2000
  end

  test "a lane sent before authentication closes the connection" do
    attach([:handshake_rejected])
    server = server(handshake: [timeout_ms: 5_000])

    {:ok, raw} =
      Quicx.connect("localhost", Server.port(server), cacertfile: @ca, alpn: ["nodewire/1"])

    {:ok, control} = Quicx.open_stream(raw, :bidi)
    :ok = Quicx.send(control, Record.encode(:preface, 16))
    {:ok, lane} = Quicx.open_stream(raw, :uni)
    frame = Wire.encode(2, 1, :erlang.term_to_binary("early"))
    :ok = Quicx.send(lane, [Record.encode(:lane, {0, 0}), Record.encode(:frame, frame)])

    assert {elapsed, {:ok, {:peer_closed, 0, ""}}} = ms(fn -> Quicx.wait_closed(raw, 4_000) end)
    assert elapsed < 1000
    assert_received {:handshake_rejected, :server, :invalid_handshake}

    # Valid credentials are too late.
    hello = Negotiation.hello([OrderedProtocol], [], %{"token" => "secret"})
    frame = Record.encode(:frame, Control.encode(:hello, hello))
    assert {:error, _} = Quicx.send(control, frame)
    Quicx.finish(lane)
    refute_receive {:got, _, _}, 100
    assert Server.connections(server) == []
  end

  test "a slow link doesn't fail a large message" do
    # 40 KB/s and a time limit of 5 s, with everything eight times as fast
    link = [bytes_per_second: 320_000, queue_bytes: 32_768]
    {_, port} = TestUdpProxy.start(Server.port(server()), link)
    client = client(port, send_timeout_ms: 625)
    eventually(fn -> Client.status(client).connection != nil end)

    message = {:job, :binary.copy("a", 2_500_000)}
    assert Client.send(client, message, timeout_ms: 20_000) == :ok
    assert_receive {:got, :server, ^message}, 10_000
  end

  test "a lane that others hold up doesn't fail" do
    # Windows this small don't overflow the proxy's queue. Recovering from that can take
    # longer than the time limit.
    server = server([], 0, stream_window: 60_000)
    {_, port} = TestUdpProxy.start(Server.port(server), bytes_per_second: 500_000)
    client = client(port, send_timeout_ms: 500, limits: [max_pending_bytes: 100_000_000])
    eventually(fn -> Client.status(client).connection != nil end)

    # The default lane goes first, for about two seconds.
    data = :binary.copy("a", 500_000)
    sends = [{{:job, data <> data}, []} | for(n <- 1..3, do: {{:chunk, data}, [key: n]})]

    results =
      sends
      |> Enum.map(fn {message, opts} ->
        Task.async(fn -> Client.send(client, message, [timeout_ms: 20_000] ++ opts) end)
      end)
      |> Task.await_many(20_000)

    assert results == [:ok, :ok, :ok, :ok]
  end

  test "a server replaces a listener that quicx has lost" do
    server = server()
    port = Server.port(server)
    listener = Process.monitor(Server.child(server, Server.Listener))

    ExUnit.CaptureLog.capture_log(fn ->
      :ok = Application.stop(:quicx)
      :ok = Application.start(:quicx)
      assert_receive {:DOWN, ^listener, :process, _, _}, 1000
      eventually(fn -> is_pid(Server.child(server, Server.Listener)) end)
    end)

    refute Server.port(server) == port
    client(Server.port(server))
    assert_receive {:nodewire, :ready, _, nil}, 2000
  end

  for {name, interval} <- [{"with", 100}, {"without", nil}] do
    test "both sides notice that quicx has stopped, #{name} heartbeats" do
      # A fixed port, which the new listener takes again
      port = Server.port(server())
      stop_supervised!(Server)
      server([heartbeat: [receive_timeout_ms: nil]], port)

      client =
        client(port,
          heartbeat: [send_interval_ms: unquote(interval)],
          reconnect: [enabled: true, initial_interval_ms: 20, interval_ms: 100]
        )

      assert_receive {:nodewire, :ready, first, nil}, 2000

      ExUnit.CaptureLog.capture_log(fn ->
        :ok = Application.stop(:quicx)
        :ok = Application.start(:quicx)
        # The server restarts, so it may not report the end of its own connection.
        assert_receive {:handled_disconnect, :client, :transport_closed}, 3000
        assert_receive {:nodewire, :ready, second, nil}, 3000
        refute second.id == first.id
      end)

      eventually(fn -> Client.status(client).connection != nil end)
      assert Client.send(client, {:job, 1}) == :ok
      assert_receive {:got, :server, {:job, 1}}, 1000
    end
  end

  test "a quiet connection stays open" do
    quiet = [heartbeat: [send_interval_ms: nil, receive_timeout_ms: nil]]
    server = server(quiet, 0, max_idle_timeout: 500)
    client = client(Server.port(server), quiet, keep_alive_interval: 100)
    assert_receive {:nodewire, :ready, conn, nil}, 2000
    refute_receive {:nodewire, :disconnected, _, _}, 1500

    assert Client.status(client).connection.phase == :ready
    assert {:ok, %{id: id}} = Server.connection(server, "node-01")
    assert id == conn.id
  end
end
