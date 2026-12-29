defmodule NodeWire.OptionsTest do
  use ExUnit.Case
  alias NodeWire.{Client, Config, Server, TestTLS}

  defp build(:client, extra), do: Config.build(TestTLS.client_opts(self(), 1, extra), :client)
  defp build(:server, extra), do: Config.build(TestTLS.server_opts(self(), extra), :server)

  test "misspelled options are rejected on both endpoints" do
    for role <- [:client, :server] do
      cases = [
        {[reconect: []], "unknown options: [:reconect]"},
        {[heartbeat: [interval_ms: 5]], "unknown heartbeat options: [:interval_ms]"},
        {[handshake: [timeout: 5]], "unknown handshake options: [:timeout]"},
        {[transport: {:tls, [port: 0, opts: []]}], "unknown transport options: [:opts]"}
      ]

      for {extra, message} <- cases do
        assert_raise ArgumentError, message, fn -> build(role, extra) end
      end
    end

    assert_raise ArgumentError, "unknown reconnect options: [:interval]", fn ->
      build(:client, reconnect: [interval: 5])
    end
  end

  test "an unknown transport is rejected" do
    for role <- [:client, :server] do
      assert_raise ArgumentError, "unknown transport", fn ->
        build(role, transport: {:carrier_pigeon, []})
      end
    end
  end

  test "options for the other endpoint are rejected" do
    assert_raise ArgumentError, "options not supported on a client: [:lifecycle_observer]", fn ->
      build(:client, lifecycle_observer: self())
    end

    for {name, value} <- [reconnect: [], reconnect_policy: %{}, tcp_user_timeout_ms: 1000] do
      assert_raise ArgumentError, "options not supported on a server: [#{inspect(name)}]", fn ->
        build(:server, [{name, value}])
      end
    end
  end

  test "a port that is already in use is reported as such" do
    Process.flag(:trap_exit, true)
    {:ok, taken} = :gen_tcp.listen(0, [])
    {:ok, port} = :inet.port(taken)
    transport = {:tls, [port: port, options: TestTLS.server_options()]}

    assert {:error, {:shutdown, {:failed_to_start_child, _, :eaddrinuse}}} =
             Server.start_link(TestTLS.server_opts(self(), transport: transport))
  end

  test "invalid TLS options are still reported as a TLS configuration failure" do
    Process.flag(:trap_exit, true)
    transport = {:tls, [port: 0, options: [versions: [:nonsense]] ++ TestTLS.server_options()]}

    assert {:error, {:shutdown, {:failed_to_start_child, _, :tls_configuration_failed}}} =
             Server.start_link(TestTLS.server_opts(self(), transport: transport))
  end

  test "a TLS version mismatch is not reported as a verification failure" do
    server_tls = [versions: [:"tlsv1.2"]] ++ TestTLS.server_options()
    transport = {:tls, [port: 0, options: server_tls]}
    server = start_supervised!({Server, TestTLS.server_opts(self(), transport: transport)})

    client_tls = [versions: [:"tlsv1.3"]] ++ TestTLS.client_options()
    transport = {:tls, [host: "localhost", port: Server.port(server), options: client_tls]}
    client = start_supervised!({Client, TestTLS.client_opts(self(), 0, transport: transport)})

    assert closed_reason(client) == :tls_handshake_failed
  end

  test "bare socket options such as :inet6 work on both endpoints" do
    transport = {:tls, [port: 0, options: [:inet6 | TestTLS.server_options()]]}
    server = start_supervised!({Server, TestTLS.server_opts(self(), transport: transport)})

    # The fixture certificate only names localhost, which may not resolve to ::1.
    options = [:inet6, verify: :verify_none]
    transport = {:tls, [host: "::1", port: Server.port(server), options: options]}
    start_supervised!({Client, TestTLS.client_opts(self(), 0, transport: transport)})

    assert_receive {:nodewire, :ready, %{peer: %{address: address}}, nil}, 2000
    assert address == {0, 0, 0, 0, 0, 0, 0, 1}
  end

  defp closed_reason(client, attempts \\ 200) do
    case Client.status(client).reason do
      nil when attempts > 0 ->
        Process.sleep(10)
        closed_reason(client, attempts - 1)

      reason ->
        reason
    end
  end

  test "TLS needs a usable address" do
    build = fn role, address -> Config.build(options(role, address), role) end

    for host <- [[], [host: nil], [host: {127, 0, 0, 1}]] do
      assert_raise ArgumentError, ~r/^TLS clients need a :host/, fn ->
        build.(:client, host ++ [port: 1])
      end
    end

    for port <- [[], [port: "5000"], [port: 65_536], [port: 0]] do
      assert_raise ArgumentError, "TLS clients need a :port from 1 to 65535", fn ->
        build.(:client, [host: "localhost"] ++ port)
      end
    end

    for port <- [[], [port: -1]] do
      assert_raise ArgumentError, "TLS servers need a :port from 0 to 65535", fn ->
        build.(:server, port)
      end
    end

    for host <- ["localhost", ~c"localhost", :localhost],
        do: assert(build.(:client, host: host, port: 1))

    assert build.(:server, port: 0)
  end

  defp options(role, address) do
    transport = {:tls, address ++ [options: []]}

    if role == :client,
      do: TestTLS.client_opts(self(), 1, transport: transport),
      else: TestTLS.server_opts(self(), transport: transport)
  end
end
