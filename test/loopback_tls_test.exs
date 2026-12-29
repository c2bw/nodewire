defmodule NodeWire.LoopbackTLSTest do
  use ExUnit.Case
  @moduletag :shared
  alias NodeWire.{Client, Connection, Server, TestTLS}

  defp pair(server_extra \\ [], client_extra \\ []) do
    {:ok, server} = start_supervised({Server, TestTLS.server_opts(self(), server_extra)})

    {:ok, client} =
      start_supervised({Client, TestTLS.client_opts(self(), Server.port(server), client_extra)})

    {server, client}
  end

  test "verified TLS bundle/ready/command/progress/result, post-send tracking and scoped notify" do
    {server, client} = pair()
    assert_receive {:bundle, client_conn}, 2000
    assert_receive {:nodewire, :ready, server_conn, nil}, 2000
    assert :ok = Server.send(server, "node-01", {:command, %{"job" => 12}}, on_sent: {:track, 12})
    assert_receive {:progress, %{"job" => 12}, [{:track, 12}], _}, 1000
    assert_receive {:result, %{"job" => 12}, [{:track, 12}], _}, 1000
    assert :ok = Connection.notify(client_conn, {:echo, "hello"})
    assert_receive {:echoed, "hello", id}
    assert id == client_conn.id
    assert {:error, {:message_not_allowed, :ready}} = Client.send(client, {:ready, %{}})
    Process.exit(server_conn.owner, :kill)
    assert_receive {:nodewire, :disconnected, %{id: sid}, _}, 1000
    assert sid == server_conn.id
    assert Server.connection(server, "node-01") == :error
    assert {:error, :stale_connection} = Connection.notify(server_conn, :old)
  end

  test "initializing identity rejects command and readiness expires independently" do
    {server, _} =
      pair([readiness_timeout_ms: 150], handler_args: %{test: self(), hold_ready: true})

    assert_receive {:bundle, _}, 2000
    assert {:error, :not_ready} = Server.send(server, "node-01", {:command, %{}})
    assert_receive {:nodewire, :disconnected, _, _}, 1000
  end

  test "duplicate identity preserves incumbent" do
    {server, _} = pair()
    assert_receive {:nodewire, :ready, incumbent, nil}, 2000

    {:ok, other} =
      start_supervised(%{
        id: :other,
        start: {Client, :start_link, [TestTLS.client_opts(self(), Server.port(server))]}
      })

    eventually(fn -> Client.status(other).reason == :duplicate_identity end)
    assert {:ok, ^incumbent} = Server.connection(server, "node-01")
  end

  test "invalid authentication is refused" do
    {server, client} = pair([], handler_args: %{test: self(), token: "wrong"})
    eventually(fn -> Client.status(client).reason == :authentication_failed end)
    assert Server.connections(server) == []
  end

  test "post-write hook failure is ambiguous and closes connection" do
    {server, _} = pair()
    assert_receive {:nodewire, :ready, _, nil}, 2000

    assert {:error, {:outcome_unknown, _}} =
             Server.send(server, "node-01", {:command, %{}}, on_sent: :crash)

    assert_receive {:nodewire, :disconnected, _, _}, 1000
  end

  test "hung authentication is killed within native deadline" do
    test = self()

    :telemetry.attach(
      "hung-authentication",
      [:node_wire, :tls_connected],
      fn _, _, metadata, _ -> send(test, {:tls_connected, metadata.role}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach("hung-authentication") end)

    {server, _} =
      pair(handler_args: %{test: self(), auth_sleep: 5000}, handshake: [timeout_ms: 80])

    assert_receive {:tls_connected, :server}, 2000
    supervisor = Server.child(server, DynamicSupervisor)
    # Polls for about two seconds, well before the callback itself would return.
    eventually(fn -> DynamicSupervisor.count_children(supervisor).active == 0 end)
    assert Server.connections(server) == []
  end

  defp eventually(fun, attempts \\ 100)
  defp eventually(fun, 0), do: assert(fun.())

  defp eventually(fun, attempts) do
    if fun.(),
      do: :ok,
      else:
        (receive do
         after
           20 -> eventually(fun, attempts - 1)
         end)
  end

  test "explicit verify_none connects and exchanges messages without a CA file" do
    server = start_supervised!({Server, TestTLS.server_opts(self())})

    port = Server.port(server)
    verify = if TestTLS.name() == :tls, do: :verify_none, else: :none
    {name, transport} = TestTLS.transport(:client, port)
    transport = {name, Keyword.put(transport, :options, verify: verify)}
    client = start_supervised!({Client, TestTLS.client_opts(self(), port, transport: transport)})

    assert_receive {:bundle, _client_conn}, 2000
    assert_receive {:nodewire, :ready, _server_conn, nil}, 2000
    assert Client.status(client).connection != nil
    assert :ok = Server.send(server, "node-01", {:command, %{"job" => 42}})
    assert_receive {:progress, %{"job" => 42}, [], _}, 1000
    assert_receive {:result, %{"job" => 42}, [], _}, 1000
  end

  @tag :tls_only
  test "client verification defaults to verify_peer and accepts a trusted server" do
    server = start_supervised!({Server, TestTLS.server_opts(self())})
    tls = Keyword.delete(TestTLS.client_options(), :verify)

    options =
      TestTLS.client_opts(self(), Server.port(server),
        transport: {:tls, [host: "localhost", port: Server.port(server), options: tls]}
      )

    config = NodeWire.Config.build(options, :client)
    assert NodeWire.Transport.TLS.socket_options(config, :handshake)[:verify] == :verify_peer

    client = start_supervised!({Client, options})
    assert_receive {:nodewire, :ready, _server_conn, nil}, 2000
    assert Client.status(client).connection != nil
  end

  @tag :tls_only
  test "invalid TLS verification modes fail at startup" do
    for verify <- [nil, false, :invalid] do
      assert_raise ArgumentError, "client TLS verify must be :verify_peer or :verify_none", fn ->
        NodeWire.Config.build(
          TestTLS.client_opts(self(), 1,
            transport: {:tls, [host: "localhost", port: 1, options: [verify: verify]]}
          ),
          :client
        )
      end
    end
  end
end
