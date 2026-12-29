defmodule NodeWire.TransportQUICTest do
  use ExUnit.Case, async: true
  alias NodeWire.{Config, TestTLS, Transport}
  alias NodeWire.Transport.QUIC
  alias NodeWire.Transport.QUIC.Record

  @ca "test/fixtures/ca.pem"
  @server_files [certfile: "test/fixtures/server.pem", keyfile: "test/fixtures/server.key"]

  defp client_config(port, transport \\ [], extra \\ []) do
    transport =
      Keyword.merge([host: "localhost", port: port, options: [cacertfile: @ca]], transport)

    Config.build(
      TestTLS.client_opts(self(), port, [transport: {:quic, transport}] ++ extra),
      :client
    )
  end

  defp listen(options \\ [ip: "127.0.0.1"]) do
    transport = {:quic, [port: 0, options: @server_files ++ options]}
    config = Config.build(TestTLS.server_opts(self(), transport: transport), :server)
    {:ok, listener} = QUIC.listen(config)
    on_exit(fn -> QUIC.close_listener(listener) end)
    {listener, config}
  end

  # The server side is accepted by another process, as in the listener.
  defp accept(listener, config) do
    test = self()

    Task.async(fn ->
      {:ok, pending} = QUIC.accept(listener)
      {:ok, conn} = QUIC.handshake(pending, config)
      :ok = QUIC.controlling_process(conn, test)
      conn
    end)
    |> Task.await()
  end

  defp connected do
    {listener, config} = listen()
    {:ok, client} = QUIC.connect(client_config(QUIC.port(listener)))
    {client, accept(listener, config)}
  end

  defp raw_client(port) do
    {:ok, client} = Quicx.connect("localhost", port, cacertfile: @ca, alpn: ["nodewire/1"])
    client
  end

  # A server connection and a raw client that has sent `data` on the control stream.
  defp raw_control(data) do
    {listener, config} = listen()
    client = raw_client(QUIC.port(listener))
    server = accept(listener, config)
    {:ok, stream} = Quicx.open_stream(client, :bidi)
    :ok = Quicx.send(stream, data)
    {client, stream, server}
  end

  defp preface, do: Record.encode(:preface, 16)
  defp frame(data), do: [preface(), Record.encode(:frame, data)]

  defp open(conn, direction, data) do
    {:ok, stream} = Quicx.open_stream(conn, direction)
    :ok = Quicx.send(stream, data)
    stream
  end

  # An unfinished stream is reset once its handle is unused.
  defp hold(stream), do: Quicx.finish(stream)

  test "frames cross in both directions" do
    {client, server} = connected()

    assert {:ok, client} = QUIC.send_control(client, "hello")
    assert {:ok, "hello", server} = QUIC.recv_control(server, 1000)
    assert {:ok, server} = QUIC.send_control(server, "accept")
    assert {:ok, server} = QUIC.send_control(server, "more")
    assert {:ok, "accept", client} = QUIC.recv_control(client, 1000)
    assert {:ok, "more", client} = QUIC.recv_control(client, 1000)
    assert {:error, :timeout, _} = QUIC.recv_control(client, 10)
    assert {:ok, {{127, 0, 0, 1}, _}} = QUIC.peername(server)
    assert {:ok, {{127, 0, 0, 1}, _}} = QUIC.peername(client)
  end

  test "handshake data stays out of inspect" do
    {client, server} = connected()
    assert {:ok, client} = QUIC.send_control(client, "hello")
    assert {:ok, client} = QUIC.send_control(client, "SENTINEL")
    assert {:ok, "hello", server} = QUIC.recv_control(server, 1000)
    # Both frames may have been read at once.
    refute inspect(server) =~ "SENTINEL"
    refute inspect(%{server | buffer: "SENTINEL"}) =~ "SENTINEL"
    QUIC.close(client, nil, 0)
  end

  test "connect errors are classed" do
    {:ok, socket} = :gen_udp.open(0, ip: {127, 0, 0, 1})
    {:ok, silent_port} = :inet.port(socket)
    config = client_config(silent_port, [], tls_handshake_timeout_ms: 300)
    {elapsed, result} = :timer.tc(fn -> QUIC.connect(config) end, :millisecond)
    assert result == {:error, :connect_failed}
    assert elapsed in 250..1000
    :gen_udp.close(socket)

    {listener, _} = listen()
    port = QUIC.port(listener)
    untrusted = client_config(port, options: [cacertfile: "test/fixtures/expired.pem"])
    assert {:error, :tls_verification_failed} = QUIC.connect(untrusted)
    assert {:refused, :tls_handshake_failed} = QUIC.accept(listener)

    assert {:error, :tls_verification_failed} =
             QUIC.connect(client_config(port, host: "127.0.0.1"))

    assert {:refused, :tls_handshake_failed} = QUIC.accept(listener)

    assert {:error, {:tls, _}} =
             Quicx.connect("localhost", port, cacertfile: @ca, alpn: ["other"])

    assert {:refused, :tls_handshake_failed} = QUIC.accept(listener)
  end

  test "IPv6 and IP hosts work" do
    {listener, config} = listen(ip: "::1")

    for host <- ["::1", ~c"::1", {0, 0, 0, 0, 0, 0, 0, 1}] do
      client = client_config(QUIC.port(listener), host: host, options: [verify: :none])
      assert {:ok, client} = QUIC.connect(client)
      server = accept(listener, config)
      assert {:ok, client} = QUIC.send_control(client, "hello")
      assert {:ok, "hello", _} = QUIC.recv_control(server, 1000)
      assert {:ok, {{0, 0, 0, 0, 0, 0, 0, 1}, _}} = QUIC.peername(client)
      QUIC.close(client, nil, 0)
    end
  end

  test "a wrong preface is refused" do
    for data <- [
          "HELLO",
          <<2, 6::32, "NWQ", 2, 16::16>>,
          <<2, 6::32, "NWQ", 1, 0::16>>,
          Record.encode(:frame, "hello"),
          [preface(), preface()]
        ] do
      {_, stream, server} = raw_control(data)
      assert {:error, :invalid_handshake, _} = QUIC.recv_control(server, 1000)
      hold(stream)
    end
  end

  test "a silent client times out" do
    {listener, config} = listen()
    client = raw_client(QUIC.port(listener))
    server = accept(listener, config)
    {elapsed, result} = :timer.tc(fn -> QUIC.recv_control(server, 200) end, :millisecond)
    assert {:error, :timeout, _} = result
    assert elapsed in 150..700
    Quicx.close(client)
  end

  test "the time limit covers the whole frame" do
    {_, stream, server} = raw_control(preface())

    # Each byte arrives well within the limit.
    writer =
      Task.async(fn ->
        for <<byte <- IO.iodata_to_binary(Record.encode(:frame, "0123456789"))>> do
          Process.sleep(60)
          Quicx.send(stream, <<byte>>)
        end
      end)

    assert {:error, :timeout, server} = QUIC.recv_control(server, 300)
    # What has arrived is kept.
    assert {:ok, "0123456789", _} = QUIC.recv_control(server, 5000)
    Task.await(writer)
    hold(stream)
  end

  test "oversized handshake records are refused before their body is read" do
    {_, stream, server} = raw_control([preface(), <<1, 16_385::32>>])
    assert {:error, :invalid_handshake, _} = QUIC.recv_control(server, 1000)
    hold(stream)

    largest = :binary.copy("a", 16_384)
    {_, stream, server} = raw_control(frame(largest))
    assert {:ok, ^largest, _} = QUIC.recv_control(server, 1000)
    hold(stream)
  end

  test "a server refuses a lane that arrives before the handshake ends" do
    {listener, config} = listen()

    # Before the control stream, and after it but before a complete frame.
    for data <- [nil, preface()] do
      client = raw_client(QUIC.port(listener))
      server = accept(listener, config)
      control = if data, do: open(client, :bidi, data)
      waiting = Task.async(fn -> receive do: (:go -> QUIC.recv_control(server, 5_000)) end)
      :ok = QUIC.controlling_process(server, waiting.pid)
      send(waiting.pid, :go)
      Process.sleep(50)
      lane = open(client, :uni, "early")

      assert {:ok, {:error, :invalid_handshake, _}} = Task.yield(waiting, 1_000)
      # Until here an unused stream could be reset.
      for stream <- [control, lane], stream, do: hold(stream)
    end
  end

  test "a server doesn't accept a client whose lane came before ACCEPT" do
    {client, control, server} = raw_control(frame("hello"))
    assert {:ok, "hello", server} = QUIC.recv_control(server, 1000)
    lane = open(client, :uni, "early")
    Process.sleep(100)
    assert {:error, :invalid_handshake, _} = QUIC.send_control(server, "accept")
    hold(lane)
    hold(control)
  end

  test "a client may get lanes before ACCEPT" do
    {client, server} = connected()
    assert {:ok, client} = QUIC.send_control(client, "hello")
    assert {:ok, "hello", server} = QUIC.recv_control(server, 1000)
    lane = open(server.quic, :uni, "early")
    assert {:error, :timeout, client} = QUIC.recv_control(client, 100)

    :erlang.garbage_collect()
    assert :ok = Quicx.send(lane, "still open")
    assert {:ok, server} = QUIC.send_control(server, "accept")
    assert {:ok, "accept", client} = QUIC.recv_control(client, 1000)
    hold(lane)
    QUIC.close(client, nil, 0)
    QUIC.close(server, nil, 0)
  end

  test "a control stream that fails at first is kept" do
    {_, stream, server} = raw_control(preface())
    :ok = Quicx.stop_sending(stream, 7)
    Process.sleep(50)
    assert {:error, :closed, server} = QUIC.recv_control(server, 1000)
    assert %{direction: :bidi} = server.control

    # Waiting for a second one would take the whole second.
    {elapsed, result} = :timer.tc(fn -> QUIC.recv_control(server, 1000) end, :millisecond)
    assert {:error, :closed, _} = result
    assert elapsed < 500
    hold(stream)
  end

  test "only a closed listener stops accepting" do
    assert {:retry, :invalid_handle} = QUIC.accept(:not_a_listener)
  end

  test "a peer that is gone is reported" do
    {client, server} = connected()
    assert {:ok, client} = QUIC.send_control(client, "hello")
    assert {:ok, "hello", server} = QUIC.recv_control(server, 1000)
    assert :ok = QUIC.close(client, nil, 0)
    assert {:error, :closed, server} = QUIC.recv_control(server, 1000)
    assert {:error, :closed, _} = QUIC.send_control(server, "late")
    assert {:error, :closed, _} = QUIC.send_control(client, "late")

    {_, stream, server} = raw_control(preface())
    :ok = Quicx.finish(stream)
    assert {:error, :closed, _} = QUIC.recv_control(server, 1000)
  end

  test "pending connections can be closed and discarded" do
    {listener, _} = listen()

    for close <- [&QUIC.close(&1, nil, 0), &QUIC.discard/1] do
      client = raw_client(QUIC.port(listener))
      {:ok, pending} = QUIC.accept(listener)
      assert :ok = close.(pending)
      assert {:ok, {:peer_closed, 0, ""}} = Quicx.wait_closed(client, 1000)
    end
  end

  test "an idle listener keeps accepting until it is closed" do
    {listener, _} = listen()
    accept = Task.async(fn -> QUIC.accept(listener) end)
    # Longer than one wait inside accept/1.
    refute Task.yield(accept, 5_300)
    QUIC.close_listener(listener)
    assert {:error, :closed} = Task.await(accept)
    assert {:error, :closed} = QUIC.accept(listener)
  end

  test "listen errors are classed" do
    {listener, config} = listen()
    in_use = %{config | transport: Keyword.put(config.transport, :port, QUIC.port(listener))}
    assert {:error, :bind} = QUIC.listen(in_use)

    for files <- [[certfile: "missing.pem"], [cert: "secret", certfile: nil]] do
      invalid = %{config | transport_opts: Keyword.merge(config.transport_opts, files)}
      assert {:error, :tls_configuration_failed} = QUIC.listen(invalid)
    end
  end

  test "messages are recognized by shape" do
    for message <- [{:quicx, :x, :y}, {:quicx_reply, :x, :y}, {:nodewire_quic, :x, :y}],
        do: assert(QUIC.own_message?(message))

    for message <- [{:quicx, :x}, {:job, 1, 2}, {}, :quicx, {:ssl, :x, :y}],
        do: refute(QUIC.own_message?(message))
  end

  test "the transport is resolved and named" do
    assert Transport.resolve!({:quic, [port: 1]}) == {QUIC, [port: 1]}
    assert QUIC.multi_lane?()
    assert Config.conn(client_config(1)).transport == :quic
  end
end
