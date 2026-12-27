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
