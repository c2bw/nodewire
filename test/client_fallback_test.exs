defmodule NodeWire.ClientFallbackTest do
  use ExUnit.Case
  alias NodeWire.{Client, Config, Server, TestTLS, TestUdpProxy}

  @files [certfile: "test/fixtures/server.pem", keyfile: "test/fixtures/server.key"]
  @ca [cacertfile: "test/fixtures/ca.pem"]
  @events [:transport_fallback, :reconnect_scheduled]

  setup do
    test = self()
    name = "fallback-#{inspect(test)}"

    :telemetry.attach_many(
      name,
      for(event <- @events, do: [:node_wire, event]),
      fn [_, event], _, metadata, _ ->
        if metadata.role == :client,
          do: send(test, {event, metadata.transport, metadata.reason})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(name) end)
  end

  defp server(transports \\ [:tls, :quic], extra \\ []) do
    listen = for t <- transports, do: {t, [port: 0, options: @files]}
    start_supervised!({Server, TestTLS.server_opts(self(), [transport: listen] ++ extra)})
  end

  defp to(transport, port, options \\ @ca),
    do: {transport, [host: "localhost", port: port, options: options]}

  defp client(transports, extra \\ []) do
    # A blocked transport is given up after this.
    defaults = [transport: transports, tls_handshake_timeout_ms: 1000]
    start_supervised!({Client, TestTLS.client_opts(self(), 1, Keyword.merge(defaults, extra))})
  end

  # Nothing answers there.
  defp blocked(server) do
    {proxy, port} = TestUdpProxy.start(Server.port(server, :quic))
    :ok = TestUdpProxy.block(proxy)
    port
  end

  # Nothing listens there.
  defp closed do
    {:ok, socket} = :gen_tcp.listen(0, [])
    {:ok, port} = :inet.port(socket)
    :gen_tcp.close(socket)
    port
  end

  defp eventually(fun, attempts \\ 500) do
    cond do
      result = fun.() -> result
      attempts == 0 -> flunk("condition not met")
      true -> Process.sleep(10) && eventually(fun, attempts - 1)
    end
  end

  test "the first transport is used if it works" do
    server = server()
    client([to(:quic, Server.port(server, :quic)), to(:tls, Server.port(server, :tls))])
    assert_receive {:nodewire, :ready, %{transport: :quic}, nil}, 5000
    refute_received {:transport_fallback, _, _}
  end

  test "a client uses TLS if UDP is blocked, without waiting for a retry" do
    server = server()
    client = client([to(:quic, blocked(server)), to(:tls, Server.port(server, :tls))])
    assert_receive {:nodewire, :ready, %{transport: :tls}, nil}, 5000
    assert_received {:transport_fallback, :quic, reason}
    assert reason in [:connect_failed, :handshake_timeout]
    refute_received {:reconnect_scheduled, _, _}
    eventually(fn -> match?(%{connection: %{transport: :tls}}, Client.status(client)) end)
    assert Client.send(client, {:progress, 1}) == :ok
  end

  test "it works in the other order, and with a port that refuses" do
    server = server()
    client([to(:tls, closed()), to(:quic, Server.port(server, :quic))])
    assert_receive {:nodewire, :ready, %{transport: :quic}, nil}, 5000
    assert_received {:transport_fallback, :tls, :connect_failed}
  end

  test "a TCP server that never answers counts as unreachable" do
    server = server()
    {:ok, silent} = :gen_tcp.listen(0, [])
    {:ok, port} = :inet.port(silent)
    client([to(:tls, port), to(:quic, Server.port(server, :quic))])
    assert_receive {:nodewire, :ready, %{transport: :quic}, nil}, 5000
  end

  test "every attempt starts with the first transport" do
    server = server()
    {proxy, port} = TestUdpProxy.start(Server.port(server, :quic))
    retry = [initial_interval_ms: 20, interval_ms: 50]
    client = client([to(:quic, port), to(:tls, closed())], reconnect: retry)
    assert_receive {:nodewire, :ready, %{transport: :quic}, nil}, 5000

    :ok = TestUdpProxy.block(proxy)
    :ok = Client.reconnect(client)
    # Both fail, and only then does it wait for a retry.
    for _ <- 1..2 do
      assert_receive {:transport_fallback, :quic, _}, 5000
      assert_receive {:reconnect_scheduled, :tls, :connect_failed}, 5000
    end
  end

  test "without reconnects, each transport is tried once" do
    server = server()
    client = client([to(:quic, blocked(server)), to(:tls, closed())])
    assert_receive {:transport_fallback, :quic, _}, 5000
    eventually(fn -> Client.status(client).reason == :connect_failed end)
    Process.sleep(200)
    refute_received {:transport_fallback, _, _}
    assert %{state: :disconnected, reason: :connect_failed} = Client.status(client)
  end

  test "a permanent connect_failed applies once every transport has failed" do
    server = server()

    policy = [
      reconnect: [initial_interval_ms: 20],
      reconnect_policy: %{connect_failed: :permanent}
    ]

    client([to(:tls, closed()), to(:quic, Server.port(server, :quic))], policy)
    assert_receive {:nodewire, :ready, %{transport: :quic}, nil}, 5000
    stop_supervised!(Client)

    client([to(:quic, blocked(server)), to(:tls, closed())], policy)
    assert_receive {:transport_fallback, :quic, _}, 5000
    refute_receive {:reconnect_scheduled, _, _}, 500
  end

  test "a refused certificate doesn't cause a fallback" do
    server = server()
    wrong = [cacertfile: "test/fixtures/renewed_ca.pem"]

    for {first, second} <- [quic: :tls, tls: :quic] do
      client =
        client([
          to(first, Server.port(server, first), wrong),
          to(second, Server.port(server, second))
        ])

      eventually(fn -> Client.status(client).reason == :tls_verification_failed end)
      refute_receive {:transport_fallback, _, _}, 200
      assert Client.status(client).reason == :tls_verification_failed
      stop_supervised!(Client)
    end
  end

  test "a refused login doesn't cause a fallback" do
    server = server()
    args = [handler_args: %{test: self(), token: "wrong"}]
    transports = [to(:quic, Server.port(server, :quic)), to(:tls, Server.port(server, :tls))]
    client = client(transports, args)
    eventually(fn -> Client.status(client).reason == :authentication_failed end)
    refute_receive {:transport_fallback, _, _}, 200
  end

  test "a handshake that times out after connecting doesn't cause a fallback" do
    server = server()
    :ok = :sys.suspend(Server.child(server, Server.Registry))
    transports = [to(:quic, Server.port(server, :quic)), to(:tls, Server.port(server, :tls))]
    client = client(transports, handshake: [timeout_ms: 500])
    eventually(fn -> Client.status(client).reason == :handshake_timeout end)
    refute_receive {:transport_fallback, _, _}, 200
    :ok = :sys.resume(Server.child(server, Server.Registry))
  end

  test "disconnecting stops an attempt between transports" do
    server = server()
    client = client([to(:quic, blocked(server)), to(:tls, Server.port(server, :tls))])
    Process.sleep(100)
    :ok = Client.disconnect(client)
    refute_receive {:transport_fallback, _, _}, 1500
    :ok = Client.reconnect(client)
    assert_receive {:nodewire, :ready, %{transport: :tls}, nil}, 5000
  end

  test "options follow each transport" do
    transports = [to(:quic, 1), to(:tls, 1)]
    opts = TestTLS.client_opts(self(), 1, transport: transports, tcp_user_timeout_ms: 1234)
    assert [quic, tls] = Config.build_all(opts, :client)
    assert {quic.send_timeout, tls.send_timeout} == {15_000, 5000}
    assert tls.tcp_user_timeout == 1234

    alone = Keyword.put(opts, :transport, [to(:quic, 1)])
    assert_raise ArgumentError, ~r/tcp_user_timeout_ms/, fn -> Client.child_spec(alone) end
    twice = Keyword.put(opts, :transport, [to(:tls, 1), to(:tls, 2)])
    assert_raise ArgumentError, ~r/only once/, fn -> Client.child_spec(twice) end
    none = Keyword.put(opts, :transport, [])
    assert_raise ArgumentError, ~r/at least one/, fn -> Client.child_spec(none) end
  end
end
