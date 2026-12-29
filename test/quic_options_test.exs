defmodule NodeWire.QuicOptionsTest do
  use ExUnit.Case, async: true
  alias NodeWire.{Config, TestTLS}
  alias NodeWire.Transport.QUIC
  alias NodeWire.Transport.QUIC.Options

  @server_files [certfile: "test/fixtures/server.pem", keyfile: "test/fixtures/server.key"]
  @managed [
    alpn: ["other"],
    max_streams: 1,
    max_uni_streams: 1,
    max_bidi_streams: 1,
    datagrams: true,
    early_data: true,
    handshake_timeout: 1,
    max_pending_handshakes: 1,
    timeout: 1
  ]

  defp client(options \\ [], extra \\ []) do
    transport = {:quic, [host: "localhost", port: 1, options: options]}
    Config.build(TestTLS.client_opts(self(), 1, [transport: transport] ++ extra), :client)
  end

  defp server(options, extra \\ []) do
    transport = {:quic, [port: 0, options: options]}
    Config.build(TestTLS.server_opts(self(), [transport: transport] ++ extra), :server)
  end

  defp with_lanes(config, max_lanes, options) do
    config = %{config | limits: Keyword.put(config.limits, :max_lanes, max_lanes)}
    Options.validate!([host: "localhost", port: 1, options: options], config)
  end

  defp assert_values(options, expected),
    do:
      assert(Keyword.take(options, Keyword.keys(expected)) |> Enum.sort() == Enum.sort(expected))

  @shared [
    stream_window: 1_048_576,
    connection_window: 18_874_368,
    max_uni_streams: 34,
    max_bidi_streams: 1,
    datagrams: false,
    alpn: ["nodewire/1"]
  ]

  test "client defaults" do
    config = client([cacertfile: "ca.pem"], tls_handshake_timeout_ms: 1234)
    assert config.transport_module == QUIC

    assert Enum.sort(config.transport_opts) ==
             Enum.sort(
               @shared ++ [cacertfile: "ca.pem", keep_alive_interval: 10_000, timeout: 1234]
             )

    assert_values(client(keep_alive_interval: 500).transport_opts, keep_alive_interval: 500)
  end

  test "server defaults" do
    config = server(@server_files, tls_handshake_timeout_ms: 1234, limits: [max_handshakes: 7])

    assert Enum.sort(config.transport_opts) ==
             Enum.sort(
               @shared ++ @server_files ++ [handshake_timeout: 1234, max_pending_handshakes: 7]
             )
  end

  test "the handshake backlog stays within what quicx allows" do
    config = server(@server_files, limits: [max_handshakes: 100_000])
    assert_values(config.transport_opts, max_pending_handshakes: 65_536)
  end

  test "managed options are refused" do
    for {key, _} = option <- @managed, build <- [&client/1, &server/1] do
      # The values of other options, such as keys, stay out of the message.
      assert_raise ArgumentError, "QUIC options managed by NodeWire: [#{inspect(key)}]", fn ->
        build.([option, key: "secret"])
      end
    end
  end

  test "the connection window covers every lane" do
    assert_raise ArgumentError, ~r/:connection_window.*18874368/, fn ->
      client(connection_window: 1_048_576)
    end

    assert_values(client(connection_window: 20_000_000).transport_opts,
      connection_window: 20_000_000
    )

    assert_values(client(stream_window: 65_536).transport_opts, connection_window: 18 * 65_536)

    assert_raise ArgumentError, ~r/268435456/, fn -> with_lanes(client(), 300, []) end

    assert_values(with_lanes(client(), 300, stream_window: 65_536),
      connection_window: 302 * 65_536,
      max_uni_streams: 602
    )

    # quicx allows 65,535 streams.
    assert_values(with_lanes(client(), 32_766, stream_window: 1024), max_uni_streams: 65_534)

    assert_raise ArgumentError, ~r/:max_lanes/, fn ->
      with_lanes(client(), 32_767, stream_window: 1024)
    end
  end

  test "invalid windows are refused" do
    for value <- [0, 1023, 67_108_865, "1048576", nil],
        do:
          assert_raise(ArgumentError, ~r/:stream_window/, fn -> client(stream_window: value) end)

    for value <- [268_435_457, "20000000", nil],
        do:
          assert_raise(ArgumentError, ~r/:connection_window/, fn ->
            client(connection_window: value)
          end)
  end

  test "the TCP timeout is refused" do
    assert_raise ArgumentError, ~r/:tcp_user_timeout_ms/, fn ->
      client([], tcp_user_timeout_ms: 1000)
    end
  end

  test "TLS options are explained" do
    for value <- [:verify_none, :verify_peer],
        do: assert_raise(ArgumentError, ~r/verify: :none/, fn -> client(verify: value) end)

    assert_values(client(verify: :none).transport_opts, verify: :none)

    assert_raise ArgumentError, ~r/:verify_client/, fn ->
      server(@server_files ++ [verify: :verify_peer])
    end

    for key <- [:certfile, :keyfile, :cacertfile] do
      error = assert_raise ArgumentError, fn -> client([{key, ~c"/private/path"}]) end
      assert error.message =~ "#{inspect(key)} must be a string"
      refute error.message =~ "private"
    end

    assert_raise ArgumentError, ~r/keyword list/, fn -> client([:inet6]) end
  end

  test "a missing or invalid address is refused without showing the other options" do
    build = fn transport ->
      transport = {:quic, transport ++ [options: [key: "KEY-SENTINEL"]]}
      Config.build(TestTLS.client_opts(self(), 1, transport: transport), :client)
    end

    for transport <- [[port: 1], [host: nil, port: 1]] do
      assert_raise ArgumentError, "QUIC clients need a :host", fn -> build.(transport) end
    end

    for port <- [[], [port: 0], [port: 70_000]] do
      transport = [host: "localhost"] ++ port

      assert_raise ArgumentError, "QUIC clients need a :port from 1 to 65535", fn ->
        build.(transport)
      end
    end
  end

  test "certificates and keys stay out of inspect" do
    config = server(cert: "CERT-SENTINEL", key: "KEY-SENTINEL")
    assert_values(config.transport_opts, cert: "CERT-SENTINEL", key: "KEY-SENTINEL")
    refute inspect(config, limit: :infinity) =~ "SENTINEL"
  end
end
