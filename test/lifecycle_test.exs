defmodule NodeWire.LifecycleTest do
  use ExUnit.Case
  @moduletag :shared
  alias NodeWire.{Client, Connection, Server, TestTLS}
  defp server(opts \\ []), do: start_supervised!({Server, TestTLS.server_opts(self(), opts)})

  defp client(server, opts \\ []),
    do: start_supervised!({Client, TestTLS.client_opts(self(), Server.port(server), opts)})

  defp eventually(fun, n \\ 100)
  defp eventually(fun, 0), do: assert(fun.())

  defp eventually(fun, n),
    do:
      if(fun.(),
        do: :ok,
        else:
          receive do
          after
            20 -> eventually(fun, n - 1)
          end
      )

  test "network break reconnects with fresh instances; old work cannot enter new session" do
    server = server()
    client = client(server, reconnect: [enabled: true, interval_ms: 30])
    assert_receive {:bundle, first_client}, 2000
    assert_receive {:nodewire, :ready, first, nil}, 2000
    Process.exit(first.owner, :kill)
    assert_receive {:nodewire, :disconnected, _, _}, 1000
    assert_receive {:bundle, next_client}, 2000
    assert_receive {:nodewire, :ready, next, nil}, 2000
    refute first.id == next.id
    refute first_client.id == next_client.id
    assert {:error, :stale_connection} = Connection.notify(first_client, {:echo, :old})
    assert :ok = Connection.notify(next_client, {:echo, :new})
    assert_receive {:echoed, :new, _}
    assert :ok = Client.disconnect(client)
    eventually(fn -> Server.connections(server) == [] end)
    refute_receive {:bundle, _}, 100
  end

  test "a client learns that its server is shutting down, and returns" do
    server = server()
    port = Server.port(server)
    reconnect = [enabled: true, initial_interval_ms: 300, interval_ms: 300]
    client = client(server, reconnect: reconnect)
    assert_receive {:nodewire, :ready, first, nil}, 2000

    :ok = stop_supervised(Server)
    eventually(fn -> Client.status(client).reason == :server_shutdown end)

    server(transport: TestTLS.transport(:server, port))
    assert_receive {:nodewire, :ready, second, nil}, 5000
    refute second.id == first.id
  end

  test "a server learns that its client is leaving" do
    server = server()
    client = client(server)

    for ending <- [:disconnect, :reconnect, :stop] do
      assert_receive {:nodewire, :ready, %{id: id}, nil}, 2000

      case ending do
        :disconnect ->
          eventually(fn -> Client.status(client).connection end)
          :ok = Client.disconnect(client)
          # For the next round
          :ok = Client.reconnect(client)

        :reconnect ->
          eventually(fn -> Client.status(client).connection end)
          :ok = Client.reconnect(client)

        :stop ->
          eventually(fn -> Client.status(client).connection end)
          :ok = stop_supervised(Client)
      end

      assert_receive {:nodewire, :disconnected, %{id: ^id}, :client_shutdown}, 2000
    end
  end

  test "a client can stay away from a server that shut down" do
    server = server()
    policy = %{server_shutdown: :permanent}
    reconnect = [enabled: true, initial_interval_ms: 10, interval_ms: 10]
    client = client(server, reconnect: reconnect, reconnect_policy: policy)
    assert_receive {:nodewire, :ready, _, nil}, 2000

    :ok = stop_supervised(Server)
    eventually(fn -> Client.status(client).reason == :server_shutdown end)
    Process.sleep(100)
    assert %{state: :disconnected, reason: :server_shutdown} = Client.status(client)
  end

  # The server waits 1.5 s for its connections.
  for {auth_ms, reason} <- [{300, :server_shutdown}, {4000, :transport_closed}] do
    test "a server stops while a client's authentication takes #{auth_ms} ms" do
      server = server(handler_args: %{test: self(), auth_sleep: unquote(auth_ms)})
      client = client(server)
      Process.sleep(150)
      :ok = stop_supervised(Server)
      eventually(fn -> Client.status(client).reason != nil end)
      assert Client.status(client).reason == unquote(reason)
    end
  end

  test "stopping a server logs nothing" do
    log =
      ExUnit.CaptureLog.capture_log(fn ->
        for _ <- 1..10 do
          client(server())
          assert_receive {:nodewire, :ready, _, nil}, 2000
          stop_supervised!(Server)
          stop_supervised!(Client)
        end
      end)

    assert log == ""
  end

  test "registry restart replaces listener and all affected owners" do
    server = server()
    client(server)
    assert_receive {:nodewire, :ready, conn, nil}, 2000
    ref = Process.monitor(conn.owner)
    Process.exit(Server.child(server, NodeWire.Server.Registry), :kill)
    assert_receive {:DOWN, ^ref, :process, _, _}, 1000
    eventually(fn -> Server.connections(server) == [] end)
  end

  test "heartbeat timeout counts only control heartbeat" do
    server = server(heartbeat: [send_interval_ms: nil, receive_timeout_ms: 100])
    client(server, heartbeat: [send_interval_ms: nil, receive_timeout_ms: nil])
    assert_receive {:nodewire, :ready, _, nil}, 2000
    assert_receive {:nodewire, :disconnected, _, :heartbeat_timeout}, 1000
  end

  test "heartbeats do not extend readiness" do
    server = server(readiness_timeout_ms: 150, heartbeat: [receive_timeout_ms: 100])

    client(server,
      handler_args: %{test: self(), hold_ready: true},
      heartbeat: [send_interval_ms: 20]
    )

    assert_receive {:bundle, _}, 2000
    assert_receive {:nodewire, :disconnected, _, _}, 1000
  end

  test "hostname mismatch prevents application credentials callback" do
    server = server()

    {name, transport} = TestTLS.transport(:client, Server.port(server))

    options =
      TestTLS.client_opts(self(), Server.port(server),
        transport: {name, Keyword.put(transport, :host, "127.0.0.1")}
      )

    client = start_supervised!({Client, options})
    eventually(fn -> Client.status(client).reason == :tls_verification_failed end)
    assert Server.connections(server) == []
    refute_receive {:bundle, _}
  end

  test "application notifications cannot expose reserved transport events" do
    server = server()
    client(server)
    assert_receive {:nodewire, :ready, conn, nil}, 2000

    fakes =
      case TestTLS.name() do
        :tls -> [{:ssl, :fake, :fake}, {:ssl_closed, :fake}]
        :quic -> [{:quicx, :fake, :fake}, {:quicx_reply, :fake, :fake}]
      end

    for message <- [{:nw_timer, :readiness, make_ref()} | fakes] do
      assert :ok = Connection.notify(conn, message)
    end

    assert :ok = Connection.notify(conn, {:echo, :still_live})
    assert_receive {:echoed, :still_live, id}, 1000
    assert id == conn.id
  end

  test "caller timeout reports an unknown outcome and never replays the request" do
    server = server()
    client(server)
    assert_receive {:nodewire, :ready, conn, nil}, 2000
    :sys.suspend(conn.owner)

    on_exit(fn ->
      try do
        :sys.resume(conn.owner)
      catch
        :exit, _ -> :ok
      end
    end)

    assert {:error, {:outcome_unknown, _}} =
             Server.send(server, "node-01", {:command, %{"once" => 1}}, timeout_ms: 20)

    :sys.resume(conn.owner)
    assert_receive {:result, %{"once" => 1}, _, _}, 1000
    refute_receive {:result, %{"once" => 1}, _, _}, 100
  end

  test "expired server identity is rejected" do
    expired = TestTLS.transport(:server, 0, certfile: "test/fixtures/expired.pem")
    server = server(transport: expired)

    client = client(server)
    eventually(fn -> Client.status(client).reason == :tls_verification_failed end)
    assert Server.connections(server) == []
  end

  test "untrusted CA prevents bootstrap" do
    server = server()

    port = Server.port(server)
    untrusted = TestTLS.transport(:client, port, cacertfile: "test/fixtures/server.pem")
    options = TestTLS.client_opts(self(), port, transport: untrusted)

    client = start_supervised!({Client, options})
    eventually(fn -> Client.status(client).reason == :tls_verification_failed end)
    assert Server.connections(server) == []
  end

  test "many connections and serialized concurrent sends" do
    server = server()
    client(server)
    assert_receive {:nodewire, :ready, _, nil}, 2000

    other =
      start_supervised!(%{
        id: :other,
        start:
          {Client, :start_link,
           [
             TestTLS.client_opts(self(), Server.port(server),
               handler_args: %{test: self(), identity: "node-02"}
             )
           ]}
      })

    assert_receive {:nodewire, :ready, %{identity: "node-02"}, nil}, 2000
    assert length(Server.connections(server)) == 2

    results =
      Task.async_stream(1..10, fn id ->
        Server.send(server, "node-01", {:command, %{"id" => id}}, on_sent: id)
      end)
      |> Enum.to_list()

    assert Enum.all?(results, &(&1 == {:ok, :ok}))

    for _ <- 1..10 do
      assert_receive {:result, %{"id" => id}, tracked, _}, 2000
      assert id in tracked
    end

    assert Client.status(other).connection.identity == "node-02"
  end

  @tag :tls_only
  test "forbidden frame is rejected before invoking the codec" do
    server = server()

    options =
      TestTLS.client_options() ++
        [
          active: false,
          mode: :binary,
          packet: 4,
          server_name_indication: ~c"localhost",
          customize_hostname_check: [
            match_fun: :public_key.pkix_verify_hostname_match_fun(:https)
          ]
        ]

    {:ok, socket} = :ssl.connect(~c"localhost", Server.port(server), options, 1000)

    hello =
      NodeWire.Negotiation.hello([NodeWire.TestProtocol], [], %{
        "node" => "raw",
        "token" => "secret"
      })

    :ok = :ssl.send(socket, NodeWire.Control.encode(:hello, hello))
    assert {:ok, _accept} = :ssl.recv(socket, 0, 1000)
    assert {:ok, _bundle} = :ssl.recv(socket, 0, 1000)
    {:ok, conn} = Server.connection(server, "raw")
    :erlang.trace_pattern({NodeWire.Codec, :decode, 2}, true, [:local])
    :erlang.trace(conn.owner, true, [:call])
    on_exit(fn -> :erlang.trace_pattern({NodeWire.Codec, :decode, 2}, false, [:local]) end)
    monitor = Process.monitor(conn.owner)
    :ok = :ssl.send(socket, NodeWire.Wire.encode(2, 3, "untrusted invalid ETF"))
    assert_receive {:DOWN, ^monitor, :process, _, _}, 1000
    refute_receive {:trace, _, :call, {NodeWire.Codec, :decode, _}}
    :ssl.close(socket)
  end

  @tag :tls_only
  test "TLS handshake concurrency is bounded before bootstrap" do
    server = server(limits: [max_handshakes: 1], tls_handshake_timeout_ms: 150)
    tasks = Server.child(server, Task.Supervisor)
    {:ok, slow} = :gen_tcp.connect(~c"localhost", Server.port(server), [:binary, active: false])
    eventually(fn -> length(Task.Supervisor.children(tasks)) == 1 end)
    {:ok, extra} = :gen_tcp.connect(~c"localhost", Server.port(server), [:binary, active: false])
    assert_closed(extra, 4)
    :gen_tcp.close(slow)
    eventually(fn -> Task.Supervisor.children(tasks) == [] end)
  end

  defp assert_closed(socket, n) when n > 0 do
    case :gen_tcp.recv(socket, 0, 1000) do
      {:ok, _tls_alert} -> assert_closed(socket, n - 1)
      {:error, :closed} -> :ok
      other -> flunk("rejected socket did not close: #{inspect(other)}")
    end
  end

  defp assert_closed(_, 0), do: flunk("too many rejection records")
end
