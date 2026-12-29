defmodule NodeWire.DoubleServerTest do
  use ExUnit.Case
  import ExUnit.CaptureLog
  alias NodeWire.{Client, Server, TestTLS}

  @server_files [certfile: "test/fixtures/server.pem", keyfile: "test/fixtures/server.key"]

  defp transports(tls \\ 0, quic \\ 0),
    do: [
      tls: [port: tls, options: @server_files],
      quic: [port: quic, options: @server_files]
    ]

  defp server(extra \\ []),
    do:
      start_supervised!(
        {Server, TestTLS.server_opts(self(), Keyword.merge([transport: transports()], extra))}
      )

  defp client(server, transport, identity, extra \\ []) do
    connect =
      {transport,
       [
         host: "localhost",
         port: Server.port(server, transport),
         options: [cacertfile: "test/fixtures/ca.pem"]
       ]}

    args = %{test: self(), identity: identity}
    opts = TestTLS.client_opts(self(), 1, [transport: connect, handler_args: args] ++ extra)
    start_supervised!({Client, opts}, id: identity)
  end

  defp ready(identity) do
    assert_receive {:nodewire, :ready, %{identity: ^identity} = conn, nil}, 5000
    conn
  end

  defp eventually(fun, attempts \\ 500) do
    cond do
      result = fun.() -> result
      attempts == 0 -> flunk("condition not met")
      true -> Process.sleep(10) && eventually(fun, attempts - 1)
    end
  end

  # The process that a failed transport restarts
  defp listener(server, transport) do
    eventually(fn ->
      pid = Server.listener(server, transport)
      is_pid(pid) && pid
    end)
  end

  test "agents on both transports are reached through one server" do
    server = server()
    client(server, :tls, "a")
    client(server, :quic, "b")
    assert %{transport: :tls} = ready("a")
    assert %{transport: :quic} = ready("b")

    connections = for c <- Server.connections(server), do: {c.identity, c.transport}
    assert Enum.sort(connections) == [{"a", :tls}, {"b", :quic}]

    for identity <- ["a", "b"], do: assert(Server.send(server, identity, {:command, 1}) == :ok)
    assert Server.disconnect(server, "b") == :ok
    assert_receive {:nodewire, :disconnected, %{identity: "b"}, _}, 2000
    assert {:ok, %{transport: :tls}} = Server.connection(server, "a")
  end

  test "each transport has a port, and the first listed is the default" do
    server = server()
    assert Server.port(server) == Server.port(server, :tls)
    assert Server.port(server, :quic) > 0
    assert_raise ArgumentError, ~r/doesn't use/, fn -> Server.port(server, :other) end
    stop_supervised!(Server)

    server = server(transport: Enum.reverse(transports()))
    assert Server.port(server) == Server.port(server, :quic)
    stop_supervised!(Server)

    server = server(transport: [hd(transports())])
    assert Server.port(server) == Server.port(server, :tls)
    assert_raise ArgumentError, ~r/doesn't use/, fn -> Server.port(server, :quic) end
  end

  test "both can use the same port number" do
    # The system only guarantees that the port is free for one of them.
    assert Enum.any?(1..10, fn _ ->
             server = server()
             port = Server.port(server)
             stop_supervised!(Server)
             opts = TestTLS.server_opts(self(), transport: transports(port, port))

             case start_supervised({Server, opts}) do
               {:ok, server} ->
                 assert Server.port(server, :tls) == port
                 assert Server.port(server, :quic) == port

               _ ->
                 false
             end
           end)
  end

  test "an identity can only be connected once, whichever transport it uses" do
    server = server()
    client(server, :tls, "a")
    ready("a")

    connect =
      {:quic,
       [
         host: "localhost",
         port: Server.port(server, :quic),
         options: [cacertfile: "test/fixtures/ca.pem"]
       ]}

    args = %{test: self(), identity: "a"}
    opts = TestTLS.client_opts(self(), 1, transport: connect, handler_args: args)
    second = start_supervised!({Client, opts}, id: :second)
    eventually(fn -> Client.status(second).reason == :duplicate_identity end)
    assert {:ok, %{transport: :tls}} = Server.connection(server, "a")
  end

  test "max_connections covers both transports" do
    server = server(limits: [max_connections: 1])
    client(server, :tls, "a")
    ready("a")
    second = client(server, :quic, "b")
    eventually(fn -> Client.status(second).reason == :server_busy end)
  end

  test "defaults follow each transport" do
    opts = TestTLS.server_opts(self(), transport: transports())
    assert [tls, quic] = NodeWire.Config.build_server(opts)
    assert {tls.send_timeout, quic.send_timeout} == {5000, 15_000}
    assert quic.limits[:max_pending_messages] == 4 * tls.limits[:max_pending_messages]
  end

  test "stopping the server tells clients on both transports" do
    server = server()
    a = client(server, :tls, "a")
    b = client(server, :quic, "b")
    ready("a")
    ready("b")
    :ok = stop_supervised(Server)
    for c <- [a, b], do: eventually(fn -> Client.status(c).reason == :server_shutdown end)
  end

  for {failing, other} <- [tls: :quic, quic: :tls], how <- [:kill, :failed] do
    @tag failing: failing, other: other, how: how
    test "a failure (#{how}) on #{failing} leaves agents on #{other} connected", context do
      %{failing: failing, other: other, how: how} = context
      # The first listed port is kept, so that the client finds the server again.
      port = eventually(fn -> free_port() end)
      server = server(transport: transports(port, port))
      retry = [reconnect: [initial_interval_ms: 50, interval_ms: 200]]
      client(server, failing, "failing", retry)
      client(server, other, "other")
      ready("failing")
      %{id: id} = ready("other")

      # One is more than a supervisor allows by default.
      times = if how == :kill, do: 4, else: 1

      capture_log(fn ->
        for _ <- 1..times do
          pid = listener(server, failing)
          ref = Process.monitor(pid)
          Process.exit(pid, how)
          assert_receive {:DOWN, ^ref, _, _, _}, 5000
          eventually(fn -> serving?(server, failing) end)
        end
      end)

      eventually(fn -> match?({:ok, %{phase: :ready}}, Server.connection(server, "failing")) end)
      assert Server.send(server, "failing", {:command, 1}) == :ok
      assert {:ok, %{id: ^id}} = Server.connection(server, "other")
      assert Server.send(server, "other", {:command, 1}) == :ok
      refute_received {:nodewire, :disconnected, %{identity: "other"}, _}
    end
  end

  test "a transport whose port was taken keeps trying, without ending the other" do
    port = eventually(fn -> free_port() end)
    server = server(transport: transports(port, port))
    client(server, :quic, "other")
    ready("other")
    pid = listener(server, :tls)

    log =
      capture_log(fn ->
        Process.exit(pid, :kill)

        taken =
          eventually(fn ->
            case :gen_tcp.listen(port, []) do
              {:ok, socket} -> socket
              _ -> nil
            end
          end)

        Process.sleep(5000)
        refute serving?(server, :tls)
        assert {:error, :not_listening} = Server.reload_certs(server)
        :gen_tcp.close(taken)
        eventually(fn -> serving?(server, :tls) end)
      end)

    assert log =~ "cannot listen on tls"
    refute_received {:nodewire, :disconnected, _, _}
    client(server, :tls, "new")
    ready("new")
  end

  test "stopping the server tells agents whose transport isn't listening" do
    server = server()
    client = client(server, :tls, "a")
    ready("a")
    pid = listener(server, :tls)

    capture_log(fn ->
      # Its connections survive this.
      Process.exit(pid, :kill)
      eventually(fn -> Server.listener(server, :tls) != pid end)
      refute serving?(server, :tls)
      :ok = stop_supervised(Server)
    end)

    eventually(fn -> Client.status(client).reason == :server_shutdown end)
  end

  test "a server whose second transport can't start returns an error" do
    Process.flag(:trap_exit, true)
    blocker = server()
    port = Server.port(blocker, :quic)
    opts = TestTLS.server_opts(self(), transport: transports(0, port))
    assert {:error, _} = Server.start_link(opts)
  end

  test "renewed certificates are used on both transports" do
    server = server()
    assert Server.reload_certs(server) == :ok
    client(server, :tls, "a")
    client(server, :quic, "b")
    ready("a")
    ready("b")
  end

  test "invalid transports raise" do
    build = &Server.child_spec(TestTLS.server_opts(self(), transport: &1))
    [tls, quic] = transports()
    assert_raise ArgumentError, ~r/at least one/, fn -> build.([]) end
    assert_raise ArgumentError, ~r/only once/, fn -> build.([tls, quic, tls]) end
    assert_raise ArgumentError, ~r/unknown transport/, fn -> build.([tls, {:udp, []}]) end

    assert_raise ArgumentError, ~r/client uses one transport/, fn ->
      Client.child_spec(TestTLS.client_opts(self(), 1, transport: [tls, quic]))
    end
  end

  defp serving?(server, transport) do
    is_integer(Server.port(server, transport))
  catch
    :exit, _ -> false
  end

  # For both TCP and UDP
  defp free_port do
    {:ok, tcp} = :gen_tcp.listen(0, [])
    {:ok, port} = :inet.port(tcp)
    udp = :gen_udp.open(port)
    :gen_tcp.close(tcp)

    with {:ok, socket} <- udp do
      :gen_udp.close(socket)
      port
    else
      _ -> nil
    end
  end
end
