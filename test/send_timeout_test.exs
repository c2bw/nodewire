defmodule NodeWire.SendTimeoutTest do
  use ExUnit.Case
  alias NodeWire.{Client, Config, Server, TestStallingProxy, TestTLS}
  alias NodeWire.Transport.TLS

  # A function, not an attribute: attributes embed a copy at every use.
  @bytes 15_000_000
  defp payload, do: String.duplicate("a", @bytes)

  defp pair(server_extra, client_extra) do
    server = start_supervised!({Server, TestTLS.server_opts(self(), server_extra)})
    {proxy, port} = TestStallingProxy.start(Server.port(server))
    client = start_supervised!({Client, TestTLS.client_opts(self(), port, client_extra)})
    assert_receive {:nodewire, :ready, _, nil}, 2000
    {server, client, proxy}
  end

  # Returns the size only, so a failing assertion never formats the payload.
  defp received_bytes(timeout) do
    receive do
      {:resource_sample, payload, _, _} -> byte_size(payload)
    after
      timeout -> nil
    end
  end

  test "a client drops a link that stalls longer than send_timeout_ms" do
    {_, client, proxy} =
      pair([], send_timeout_ms: 200, heartbeat: [send_interval_ms: 50])

    TestStallingProxy.stall(proxy, 1500)
    Client.send(client, {:resource_sample, payload()})
    assert received_bytes(2500) == nil
    assert %{state: :disconnected, reason: :transport_closed} = Client.status(client)
  end

  test "a client keeps a link that recovers within send_timeout_ms" do
    {_, client, proxy} =
      pair([], send_timeout_ms: 10_000, heartbeat: [send_interval_ms: 50])

    TestStallingProxy.stall(proxy, 1500)
    assert :ok = Client.send(client, {:resource_sample, payload()})
    assert received_bytes(5000) == @bytes
    assert %{state: :negotiated} = Client.status(client)
  end

  test "a server applies send_timeout_ms to accepted connections" do
    {server, _, proxy} = pair([send_timeout_ms: 200], [])
    # Preparing the payloads can take a while too.
    TestStallingProxy.stall(proxy, 6000)

    results = for _ <- 1..2, do: Server.send(server, "node-01", {:command, payload()})
    assert {:error, {:outcome_unknown, :write_failed}} in results
  end

  test "the default is longer where many lanes share the link" do
    files = [certfile: "server.pem", keyfile: "server.key"]

    for {transport, default} <- [
          {{:tls, [host: "localhost", port: 1]}, 5_000},
          {{:quic, [host: "localhost", port: 1]}, 15_000},
          {{NodeWire.TestTransport, [host: "test", port: 1]}, 15_000}
        ],
        role <- [:client, :server] do
      {name, address} = transport
      options = if role == :server and name == :quic, do: files, else: []
      extra = [transport: {name, address ++ [options: options]}]

      build = fn extra ->
        opts =
          if role == :client,
            do: TestTLS.client_opts(self(), 1, extra),
            else: TestTLS.server_opts(self(), extra)

        Config.build(opts, role).send_timeout
      end

      assert build.(extra) == default

      for ms <- [1, 5_000, 15_000, 60_000],
          do: assert(build.([send_timeout_ms: ms] ++ extra) == ms)
    end
  end

  test "send_timeout_ms defaults to 5,000 and must be a positive integer" do
    for role <- [:client, :server] do
      base =
        if role == :client,
          do: TestTLS.client_opts(self(), 1),
          else: TestTLS.server_opts(self())

      sockets = &TLS.socket_options(Config.build(&1, role), :handshake)
      assert sockets.(base)[:send_timeout] == 5000
      assert sockets.([send_timeout_ms: 30_000] ++ base)[:send_timeout] == 30_000

      for bad <- [0, nil, :infinity] do
        assert_raise ArgumentError, "invalid timer configuration", fn ->
          Config.build([send_timeout_ms: bad] ++ base, role)
        end
      end
    end
  end
end
