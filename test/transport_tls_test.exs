defmodule NodeWire.TransportTLSTest do
  use ExUnit.Case
  alias NodeWire.{Config, TestTLS, Transport}
  alias NodeWire.Transport.TLS

  defp client_config(port, extra \\ []) do
    transport =
      Keyword.merge(
        [host: "localhost", port: port, options: TestTLS.client_options()],
        extra
      )

    Config.build(TestTLS.client_opts(self(), port, transport: {:tls, transport}), :client)
  end

  defp listen do
    config = Config.build(TestTLS.server_opts(self()), :server)
    {:ok, listener} = TLS.listen(config)
    on_exit(fn -> TLS.close_listener(listener) end)
    {listener, config}
  end

  # Both connections end up owned by the test process.
  defp connected do
    {listener, config} = listen()
    client_config = client_config(TLS.port(listener))
    test = self()

    client =
      Task.async(fn ->
        {:ok, conn} = TLS.connect(client_config)
        :ok = TLS.controlling_process(conn, test)
        conn
      end)

    {:ok, pending} = TLS.accept(listener)
    {:ok, server} = TLS.handshake(pending, config)
    {Task.await(client), server}
  end

  defp receive_frame(conn) do
    conn = TLS.next(conn)
    assert_receive {:ssl, _, _} = message, 1000
    assert {[{:frame, frame}], conn} = TLS.handle_message(message, conn)
    {frame, conn}
  end

  # A TLS alert may come before the close.
  defp closed?(socket) do
    case :gen_tcp.recv(socket, 0, 1000) do
      {:ok, _} -> closed?(socket)
      {:error, reason} -> reason == :closed
    end
  end

  test "frames cross in both directions" do
    {client, server} = connected()

    assert {:ok, client} = TLS.send_control(client, "hello")
    assert {:ok, "hello", server} = TLS.recv_control(server, 1000)
    assert {:ok, _} = TLS.send_control(server, "accept")
    assert {:ok, "accept", client} = TLS.recv_control(client, 1000)
    assert {:error, :timeout, _} = TLS.recv_control(client, 10)
  end

  test "messages are delivered one at a time after next/1" do
    {client, server} = connected()
    client = TLS.activate(client)
    server = TLS.activate(server)
    # Larger than the handshake limit.
    large = :binary.copy("a", 100_000)

    assert {:ok, client} = TLS.send_message(client, :default, make_ref(), large)
    assert {:ok, _} = TLS.send_message(client, :default, make_ref(), "second")
    refute_receive {:ssl, _, _}, 100

    assert {^large, server} = receive_frame(server)
    refute_receive {:ssl, _, _}, 100
    assert {"second", _} = receive_frame(server)
  end

  test "lanes don't change the bytes" do
    {client, server} = connected()
    client = TLS.activate(client)
    server = TLS.activate(server)

    for lane <- [:default, :none, {:files, {:key, 1}}],
        do: assert({:ok, _} = TLS.send_message(client, lane, make_ref(), "same"))

    for _ <- 1..3, do: assert({"same", _} = receive_frame(server))
  end

  test "a closed peer is reported" do
    {client, server} = connected()
    server = TLS.activate(server)
    assert :ok = TLS.close(client, nil, 0)
    TLS.next(server)
    assert_receive {:ssl_closed, _} = message, 1000
    assert {[{:closed, :transport_closed}], _} = TLS.handle_message(message, server)
  end

  test "the last frame arrives before the connection closes" do
    {client, server} = connected()

    # A session ends after closing.
    {closer, ref} =
      spawn_monitor(fn ->
        receive do
          :close -> :ok = TLS.close(server, "reject", 500)
        end
      end)

    :ok = TLS.controlling_process(server, closer)
    send(closer, :close)
    assert {:ok, "reject", client} = TLS.recv_control(client, 1000)
    # The peer may close first, until the time is up.
    assert {:error, :timeout, client} = TLS.recv_control(client, 200)
    assert {:error, :closed, _} = TLS.recv_control(client, 1000)
    assert_receive {:DOWN, ^ref, :process, _, :normal}, 1000
  end

  test "a close ends as soon as the peer has closed" do
    {client, server} = connected()

    peer =
      Task.async(fn ->
        {:ok, "reject", client} = TLS.recv_control(client, 1000)
        TLS.close(client, nil, 0)
      end)

    {elapsed, :ok} = :timer.tc(fn -> TLS.close(server, "reject", 5000) end, :millisecond)
    assert elapsed < 1000
    Task.await(peer)
  end

  test "a failed control frame reports the reason" do
    {client, _} = connected()
    TLS.close(client, nil, 0)
    # :closed, or :einval while the socket is still shutting down.
    assert {:error, reason, ^client} = TLS.send_control(client, "late")
    assert reason in [:closed, :einval]
  end

  test "messages are recognized by shape" do
    {client, _} = connected()

    for message <- [
          {:ssl, :x, :y},
          {:ssl_closed, :x},
          {:ssl_error, :x, :y},
          {:ssl_passive, :x}
        ] do
      assert TLS.own_message?(message)
      # Another connection's message isn't this one's.
      assert TLS.handle_message(message, client) == :unknown
    end

    for message <- [{:job, 1}, {}, :ssl], do: refute(TLS.own_message?(message))
  end

  test "connect errors are classed" do
    {:ok, socket} = :gen_tcp.listen(0, [])
    {:ok, closed_port} = :inet.port(socket)
    :gen_tcp.close(socket)
    assert {:error, :connect_failed} = TLS.connect(client_config(closed_port))

    {listener, config} = listen()
    client_config = client_config(TLS.port(listener), host: "127.0.0.1")
    client = Task.async(fn -> TLS.connect(client_config) end)
    {:ok, pending} = TLS.accept(listener)
    assert {:error, :tls_handshake_failed} = TLS.handshake(pending, config)
    assert {:error, :tls_verification_failed} = Task.await(client)
  end

  test "a failed handshake leaves the connection for close/3" do
    {listener, config} = listen()
    {:ok, client} = :gen_tcp.connect(~c"localhost", TLS.port(listener), active: false)
    :gen_tcp.send(client, "GET / HTTP/1.1\r\n\r\n")
    {:ok, pending} = TLS.accept(listener)

    {elapsed, result} = :timer.tc(fn -> TLS.handshake(pending, config) end, :millisecond)
    assert result == {:error, :tls_handshake_failed}
    assert elapsed < 1000

    close = Task.async(fn -> TLS.close(pending, nil, 0) end)
    assert closed?(client)
    :gen_tcp.close(client)
    assert :ok = Task.await(close)
  end

  test "a discarded connection is closed" do
    {listener, _} = listen()
    {:ok, client} = :gen_tcp.connect(~c"localhost", TLS.port(listener), active: false)
    {:ok, pending} = TLS.accept(listener)
    assert :ok = TLS.discard(pending)
    assert closed?(client)
  end

  test "listen errors are classed" do
    {listener, config} = listen()
    port = TLS.port(listener)
    in_use = %{config | transport: Keyword.put(config.transport, :port, port)}
    assert {:error, :eaddrinuse} = TLS.listen(in_use)

    invalid = put_in(config.transport_opts.tls[:versions], [:invalid])
    assert {:error, :tls_configuration_failed} = TLS.listen(invalid)

    TLS.close_listener(listener)
    assert {:error, :closed} = TLS.accept(listener)
  end

  test "options are split into TLS options and socket flags" do
    config = client_config(1, options: [:inet6, cacertfile: ~c"ca.pem"])
    assert config.transport_module == TLS

    assert config.transport_opts == %{
             tls: [verify: :verify_peer, cacertfile: ~c"ca.pem"],
             socket_flags: [:inet6]
           }

    assert_raise ArgumentError, "client TLS verify must be :verify_peer or :verify_none", fn ->
      TLS.validate!([host: "localhost", port: 1, options: [verify: :sometimes]], config)
    end
  end

  test "transports are resolved" do
    assert Transport.resolve!({:tls, [port: 1]}) == {TLS, [port: 1]}
    assert Transport.resolve!({TLS, [port: 1]}) == {TLS, [port: 1]}

    for unknown <- [{:carrier_pigeon, []}, {Enum, []}, :tls, nil] do
      assert_raise ArgumentError, "unknown transport", fn -> Transport.resolve!(unknown) end
    end
  end
end
