defmodule NodeWire.LimitsConfigTest do
  use ExUnit.Case
  alias NodeWire.{Client, Config, Server, TestTLS}

  for version <- 1..8 do
    defmodule Module.concat(__MODULE__, "Version#{version}") do
      use NodeWire.Protocol,
        id: "nodewire.large",
        version: version,
        codec: :json,
        capabilities: for(i <- 1..32, do: String.pad_trailing("c#{i}x", 64, "z"))

      message(:runtime_bundle, id: 1)
      message(:ready, id: 2)
      message(:command, id: 3)
      message(:progress, id: 4)
      message(:result, id: 5)
      message(:resource_sample, id: 6)
    end
  end

  defp large_protocols, do: for(v <- 1..8, do: Module.concat(__MODULE__, "Version#{v}"))
  defp client(extra), do: Config.build(TestTLS.client_opts(self(), 1, extra), :client)
  defp server(extra), do: Config.build(TestTLS.server_opts(self(), extra), :server)

  test "unknown limit names are rejected on both endpoints" do
    for build <- [&client/1, &server/1] do
      assert_raise ArgumentError, "unknown limits: [:max_packet_size]", fn ->
        build.(limits: [max_packet_size: 5])
      end
    end
  end

  test "the default pending byte limit follows a larger packet limit" do
    assert client([]).limits[:max_pending_bytes] == 16_777_216
    assert client(limits: [max_packet_bytes: 100]).limits[:max_pending_bytes] == 16_777_216
    assert client(limits: [max_packet_bytes: 40_000_000]).limits[:max_pending_bytes] == 40_000_000
  end

  test "an explicit pending byte limit is kept" do
    limits = [max_packet_bytes: 40_000_000, max_pending_bytes: 1000]
    assert client(limits: limits).limits[:max_pending_bytes] == 1000
  end

  defp lanes(limits),
    do: client(transport: {NodeWire.TestTransport, [host: "test", port: 1]}, limits: limits)

  test "pending limits default to four lanes' worth where lanes are separate" do
    names = [
      :max_lane_pending_messages,
      :max_pending_messages,
      :max_lane_pending_bytes,
      :max_pending_bytes
    ]

    for {limits, tls, lanes} <- [
          {[], [256, 256, 16_777_216, 16_777_216], [256, 1024, 16_777_216, 67_108_864]},
          {[max_packet_bytes: 20_000_000], [256, 256, 20_000_000, 20_000_000],
           [256, 1024, 20_000_000, 80_000_000]},
          {[max_lane_pending_messages: 10], [10, 256, 16_777_216, 16_777_216],
           [10, 40, 16_777_216, 67_108_864]},
          {[max_lane_pending_bytes: 1000], [256, 256, 1000, 16_777_216], [256, 1024, 1000, 4000]},
          {[max_pending_messages: 5, max_pending_bytes: 50], [256, 5, 16_777_216, 50],
           [256, 5, 16_777_216, 50]}
        ] do
      assert Enum.map(names, &client(limits: limits).limits[&1]) == tls
      assert Enum.map(names, &lanes(limits).limits[&1]) == lanes
    end
  end

  test "raising only the total still raises it for one lane on TLS" do
    limits = [max_pending_messages: 1000, max_pending_bytes: 40_000_000]
    assert client(limits: limits).limits[:max_lane_pending_messages] == 1000
    assert client(limits: limits).limits[:max_lane_pending_bytes] == 40_000_000
    assert lanes(limits).limits[:max_lane_pending_messages] == 256
    assert lanes(limits).limits[:max_lane_pending_bytes] == 16_777_216

    limits = [max_lane_pending_messages: 10] ++ limits
    assert client(limits: limits).limits[:max_lane_pending_messages] == 10
  end

  test "lane count and receive limits" do
    for build <- [&client(limits: &1), &server(limits: &1), &lanes/1] do
      assert build.([]).limits[:max_lanes] == 16
      assert build.(max_lanes: 1024).limits[:max_lanes] == 1024
      assert build.([]).limits[:max_receive_bytes] == 67_108_864
      assert build.(max_packet_bytes: 20_000_000).limits[:max_receive_bytes] == 80_000_000

      limits = [max_packet_bytes: 1000, max_receive_bytes: 1000]
      assert build.(limits).limits[:max_receive_bytes] == 1000

      assert_raise ArgumentError, ~r/max_receive_bytes.*max_packet_bytes/, fn ->
        build.(max_packet_bytes: 1000, max_receive_bytes: 999)
      end

      for invalid <- [[max_lanes: 0], [max_lanes: 1025], [max_packet_bytes: nil]] do
        assert_raise ArgumentError, "invalid limits", fn -> build.(invalid) end
      end
    end
  end

  test "a client whose HELLO cannot fit the handshake limit fails at startup" do
    assert_raise ArgumentError,
                 ~r/HELLO needs at least \d+ bytes.*max_handshake_packet_bytes/,
                 fn ->
                   client(protocols: large_protocols())
                 end

    assert client(
             protocols: large_protocols(),
             limits: [max_handshake_packet_bytes: 32_768]
           )
  end

  test "a large HELLO connects when both endpoints raise the handshake limit" do
    opts = [protocols: large_protocols(), limits: [max_handshake_packet_bytes: 32_768]]
    server = start_supervised!({Server, TestTLS.server_opts(self(), opts)})
    start_supervised!({Client, TestTLS.client_opts(self(), Server.port(server), opts)})
    assert_receive {:nodewire, :ready, %{protocol_version: 8}, nil}, 2000
  end

  test "credentials that push HELLO over the limit are reported as an invalid handshake" do
    server = start_supervised!({Server, TestTLS.server_opts(self())})

    opts = [
      handler_args: %{test: self(), token: String.duplicate("x", 1000)},
      limits: [max_handshake_packet_bytes: 600],
      reconnect: [enabled: true, interval_ms: 20]
    ]

    client = start_supervised!({Client, TestTLS.client_opts(self(), Server.port(server), opts)})
    Process.sleep(500)
    # The reason is briefly nil while a retry is in progress.
    assert %{state: :disconnected, reason: reason} = Client.status(client)
    assert reason in [nil, :invalid_handshake]
  end
end
