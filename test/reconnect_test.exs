defmodule NodeWire.CrashingHandler do
  use NodeWire.Handler
  defdelegate init(args), to: NodeWire.TestHandler
  defdelegate handshake_data(conn, state), to: NodeWire.TestHandler
  defdelegate validate_message(name, payload, conn, state), to: NodeWire.TestHandler
  def handle_message({:command, :crash}, _, _), do: raise("bad job")
  def handle_message({:command, :stop}, _, state), do: {:stop, :maintenance, state}
  defdelegate handle_message(message, conn, state), to: NodeWire.TestHandler
end

defmodule NodeWire.ReconnectTest do
  use ExUnit.Case
  alias NodeWire.{Client, Config, Server, TestTLS}

  setup do
    test = self()
    id = {__MODULE__, make_ref()}

    :telemetry.attach(
      id,
      [:node_wire, :reconnect_scheduled],
      fn _, _, metadata, _ -> send(test, {:retry, metadata.reason}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(id) end)
  end

  @fast [reconnect: [initial_interval_ms: 20, interval_ms: 100]]

  defp server(extra \\ []), do: start_supervised!({Server, TestTLS.server_opts(self(), extra)})

  defp client(server, extra) do
    opts = Keyword.merge([handler: NodeWire.CrashingHandler], extra)
    start_supervised!({Client, TestTLS.client_opts(self(), Server.port(server), opts)})
  end

  defp eventually(fun, attempts \\ 200) do
    unless fun.() do
      if attempts == 0, do: flunk("condition was never met")
      Process.sleep(10)
      eventually(fun, attempts - 1)
    end
  end

  test "a client recovers after its handler crashes" do
    server = server()
    client(server, @fast)
    assert_receive {:nodewire, :ready, first, nil}, 2000
    Server.send(server, "node-01", {:command, :crash})
    assert_receive {:retry, %NodeWire.Error{stage: :callback, code: :handle_message}}, 1000
    assert_receive {:nodewire, :ready, second, nil}, 2000
    assert first.id != second.id
  end

  test "a client keeps retrying refused credentials" do
    server = server()
    client(server, [handler_args: %{test: self(), token: "wrong"}] ++ @fast)
    for _ <- 1..3, do: assert_receive({:retry, :authentication_failed}, 2000)
  end

  test "a failed certificate check is retried" do
    server = server()

    client(
      server,
      [
        transport:
          {:tls,
           [host: "127.0.0.1", port: Server.port(server), options: TestTLS.client_options()]}
      ] ++ @fast
    )

    for _ <- 1..3, do: assert_receive({:retry, :tls_verification_failed}, 2000)
  end

  test "any reason can be made permanent, including error codes and security failures" do
    server = server()

    cases = [
      {:command, :crash, :handle_message},
      {:command, :stop, :maintenance}
    ]

    for {name, payload, key} <- cases do
      client = client(server, [reconnect_policy: %{key => :permanent}] ++ @fast)
      assert_receive {:nodewire, :ready, _, nil}, 2000
      Server.send(server, "node-01", {name, payload})
      eventually(fn -> Client.status(client).reason != nil end)
      refute_receive {:retry, _}, 200
      stop_supervised!(Client)
    end

    policy = %{authentication_failed: :permanent}
    args = %{test: self(), token: "wrong"}
    client = client(server, [reconnect_policy: policy, handler_args: args] ++ @fast)
    eventually(fn -> Client.status(client).reason == :authentication_failed end)
    refute_receive {:retry, _}, 200
  end

  test "a repeatedly crashing handler backs off even though it reconnects" do
    server = server()
    client(server, reconnect: [initial_interval_ms: 20, interval_ms: 10_000])

    crashes =
      for _ <- 1..200, reduce: 0 do
        n ->
          Process.sleep(10)
          if Server.send(server, "node-01", {:command, :crash}) == :ok, do: n + 1, else: n
      end

    # Doubling from 20 ms allows about seven attempts in two seconds, not dozens.
    assert crashes in 3..10
  end

  test "retry delays double up to interval_ms and are spread out" do
    reconnect = Config.build(TestTLS.client_opts(self(), 1, reconnect: []), :client).reconnect

    for {attempt, longest} <- [{0, 1000}, {1, 2000}, {4, 16_000}, {5, 20_000}, {5000, 20_000}] do
      delays = for _ <- 1..200, do: Client.retry_delay(attempt, reconnect)
      assert Enum.all?(delays, &(&1 in div(longest, 2)..longest))
      assert length(Enum.uniq(delays)) > 50
    end
  end

  test "interval_ms below the initial delay caps it" do
    opts = TestTLS.client_opts(self(), 1, reconnect: [interval_ms: 40])
    assert Client.retry_delay(0, Config.build(opts, :client).reconnect) in 20..40
  end

  test "the initial delay must be a positive integer" do
    for bad <- [0, nil, 1.5] do
      opts = TestTLS.client_opts(self(), 1, reconnect: [initial_interval_ms: bad])

      assert_raise ArgumentError, "invalid reconnect configuration", fn ->
        Config.build(opts, :client)
      end
    end
  end
end
